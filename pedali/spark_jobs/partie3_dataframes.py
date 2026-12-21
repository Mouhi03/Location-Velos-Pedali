"""Partie 3 - Spark SQL et DataFrames."""
import sys
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, TimestampType)
from common import get_spark, timer, LAKE

args = [a for a in sys.argv[1:] if not a.startswith("--")]
HIST = args[0] if len(args) > 0 else f"{LAKE}/bronze/history/trips_history.jsonl"
STATIONS = args[1] if len(args) > 1 else f"{LAKE}/bronze/ref/stations.json"
OUT = args[2] if len(args) > 2 else f"{LAKE}/silver/trips_history/"
NOPAUSE = "--no-pause" in sys.argv

spark = get_spark("Pedali-Partie3-DataFrames")
spark.sparkContext.setLogLevel("WARN")
times = {}

# ------------------------------------------------------------ 1. Schemas explicites (pas d'inference)
trips_schema = StructType([
    StructField("trip_id", StringType(), True),
    StructField("user_id", StringType(), True),
    StructField("vehicle_id", StringType(), True),
    StructField("vehicle_type", StringType(), True),
    StructField("start_station", StringType(), True),
    StructField("end_station", StringType(), True),
    StructField("city", StringType(), True),
    StructField("status", StringType(), True),
    StructField("duration_s", IntegerType(), True),
    StructField("distance_km", DoubleType(), True),
    StructField("battery_pct", IntegerType(), True),
    StructField("price_mad", DoubleType(), True),
    StructField("event_time", TimestampType(), True),
])
# ADAPTER les noms de champs si stations.json en utilise d'autres (voir README)
stations_schema = StructType([
    StructField("station_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("zone_type", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])

trips = spark.read.schema(trips_schema).json(HIST)
# stations.json : tableau JSON -> multiLine ; si c'est du JSON Lines, retirer l'option
stations = spark.read.schema(stations_schema).option("multiLine", "true").json(STATIONS)
n_st = stations.count()
print("Stations lues :", n_st, "(attendu : 400)")
print("Stations avec station_id nul (schema a adapter ?) :", stations.filter("station_id IS NULL").count())
trips.printSchema()
stations.printSchema()

ended = trips.filter(F.col("status") == "ENDED").dropDuplicates(["trip_id", "status"]).cache()
print("Trajets ENDED (dedup) :", ended.count())

# ------------------------------------------------------------ 2. CA par ville : DataFrame puis SQL
with timer("DF CA par ville", times):
    ca_df = (ended.groupBy("city").agg(F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                                       F.count("*").alias("nb_trajets"))
                  .orderBy(F.desc("ca_mad")))
    ca_df.show()

ended.createOrReplaceTempView("trips_ended")
with timer("SQL CA par ville", times):
    spark.sql("""
        SELECT city, ROUND(SUM(price_mad), 2) AS ca_mad, COUNT(*) AS nb_trajets
        FROM trips_ended GROUP BY city ORDER BY ca_mad DESC
    """).show()

# ------------------------------------------------------------ 3. Jointure avec le referentiel stations
st = stations.select(F.col("station_id"), F.col("district"), F.col("zone_type"),
                     F.col("capacity"), F.col("city").alias("station_city"))
joined = ended.join(st, ended.start_station == st.station_id, "left")
print("Trajets sans station de depart dans le referentiel :",
      joined.filter(F.col("station_id").isNull()).count())

with timer("DF trajets+CA par zone et ville", times):
    zone = (joined.groupBy("city", "zone_type")
                  .agg(F.count("*").alias("nb_trajets"),
                       F.round(F.sum("price_mad"), 2).alias("ca_mad"))
                  .orderBy("city", F.desc("nb_trajets")))
    zone.show(50, truncate=False)

# ------------------------------------------------------------ 4. UDF vs when/otherwise
@F.udf(returnType=StringType())
def trip_band_udf(d):
    if d is None:
        return None
    if d < 600:
        return "court"
    if d <= 1800:
        return "moyen"
    return "long"

def trip_band_native(col):
    return (F.when(col.isNull(), F.lit(None))
             .when(col < 600, "court").when(col <= 1800, "moyen").otherwise("long"))

def bench(label, df):
    with timer(label, times):
        df.groupBy("band").count().write.format("noop").mode("overwrite").save()

# on repart du fichier (sans cache) ; essai 1 = echauffement, essai 2 = mesure retenue
base = spark.read.schema(trips_schema).json(HIST).filter(F.col("status") == "ENDED")
for i in (1, 2):
    bench(f"UDF python trip_band (essai {i})", base.withColumn("band", trip_band_udf("duration_s")))
    bench(f"when/otherwise trip_band (essai {i})", base.withColumn("band", trip_band_native(F.col("duration_s"))))
print("\nPlan avec UDF (noter BatchEvalPython) :")
base.withColumn("band", trip_band_udf("duration_s")).explain()
print("Plan natif :")
base.withColumn("band", trip_band_native(F.col("duration_s"))).explain()

# ------------------------------------------------------------ 5. Silver Parquet partitionne par city
silver = (joined.withColumn("trip_band", trip_band_native(F.col("duration_s")))
                .select("trip_id", "user_id", "vehicle_id", "vehicle_type", "start_station",
                        "end_station", "city", "status", "duration_s", "distance_km",
                        "battery_pct", "price_mad", "event_time",
                        "district", "zone_type", "trip_band"))
with timer("Ecriture Silver Parquet (partitionBy city)", times):
    silver.write.mode("overwrite").partitionBy("city").parquet(OUT)
print("Silver ecrit :", OUT, "| relecture :", spark.read.parquet(OUT).count(), "lignes")

# ------------------------------------------------------------ 6. explain(True) sur la jointure
print("\n=============== explain(True) - jointure (strategie choisie par Catalyst) ===============")
joined.groupBy("city", "zone_type").agg(F.count("*"), F.sum("price_mad")).explain(True)

print("\n=============== explain - broadcast desactive (SortMergeJoin) ===============")
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
ended.join(st, ended.start_station == st.station_id, "left").groupBy("city", "zone_type").count().explain()
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

print("\n== Resume des temps ==")
for k, v in times.items():
    print(f"{k:<50}{v:>8.2f} s")
if not NOPAUSE:
    print("\nSpark UI : http://localhost:4040 (onglets SQL / Stages)")
    input("Entree pour fermer la session (captures Spark UI)...")
spark.stop()
