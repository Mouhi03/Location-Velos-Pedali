"""Briques communes aux Parties 4 et 5 : schemas, session avec Delta, checkpoints, ecoute des offsets."""
import json
import os
import sys

from pyspark.sql import functions as F
from pyspark.sql.streaming import StreamingQueryListener
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType,
                               DoubleType, TimestampType)

from common import get_spark, LAKE

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:29092")
TOPIC = os.getenv("KAFKA_TOPIC", "trips")
MONITOR_GROUP = os.getenv("MONITOR_GROUP", "pedali-monitor")
CKPT = f"{LAKE}/checkpoints"

# Meme schema que la Partie 3 (explicite, sans inference)
TRIPS_SCHEMA = StructType([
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
STATIONS_SCHEMA = StructType([
    StructField("station_id", StringType(), True),
    StructField("name", StringType(), True),
    StructField("city", StringType(), True),
    StructField("district", StringType(), True),
    StructField("zone_type", StringType(), True),
    StructField("capacity", IntegerType(), True),
    StructField("latitude", DoubleType(), True),
    StructField("longitude", DoubleType(), True),
])


def get_stream_spark(app_name, extra_conf=None, master=None):
    """Session pour le streaming : Delta Lake active, ordonnanceur FAIR (plusieurs requetes en parallele),
    4 partitions de shuffle (= 4 partitions d'etat ; ce nombre est FIXE dans le checkpoint)."""
    conf = {
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.scheduler.mode": "FAIR",
        "spark.sql.shuffle.partitions": "4",
        "spark.cores.max": "3",
        "spark.driver.memory": "2g",
        "spark.sql.session.timeZone": "UTC",
        "spark.sql.streaming.metricsEnabled": "true",
    }
    conf.update(extra_conf or {})
    spark = get_spark(app_name, master=master, extra_conf=conf)
    spark.sparkContext.setLogLevel("WARN")
    return spark


def read_kafka(spark, starting="earliest", max_per_trigger=None):
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
         .option("subscribe", TOPIC)
         .option("startingOffsets", starting)     # utilise seulement au 1er demarrage (sans checkpoint)
         .option("failOnDataLoss", "false"))
    if max_per_trigger:
        r = r.option("maxOffsetsPerTrigger", str(max_per_trigger))
    return r.load()


def parse_trips(raw):
    """value (binaire) -> colonnes typees avec from_json."""
    return (raw.select(F.from_json(F.col("value").cast("string"), TRIPS_SCHEMA).alias("t"))
               .select("t.*"))


def read_stations(spark):
    return (spark.read.schema(STATIONS_SCHEMA).option("multiLine", "true")
                 .json(f"{LAKE}/bronze/ref/stations.json"))


def trip_band(col):
    """court (< 10 min) / moyen (10-30 min) / long (> 30 min) - version native (pas d'UDF)."""
    return (F.when(col.isNull(), F.lit(None)).when(col < 600, "court")
             .when(col <= 1800, "moyen").otherwise("long"))


def reset_path(spark, path):
    """Supprime recursivement un dossier S3A (checkpoint / sink) via l'API Hadoop."""
    jvm = spark._jvm
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(spark._jsc.hadoopConfiguration())
    if fs.exists(p):
        fs.delete(p, True)
        print(f"[reset] {path} supprime")


class OffsetMonitor(StreamingQueryListener):
    """Apres chaque micro-batch, recopie l'offset traite dans le consumer group Kafka `pedali-monitor`.
    Spark stocke ses offsets dans le CHECKPOINT et ne les 'commit' pas dans Kafka ; cette recopie sert
    uniquement a pouvoir comparer avec `kafka-consumer-groups.sh --describe` (monitoring, lag)."""

    def __init__(self, query_name_filter):
        super().__init__()
        self.filter = query_name_filter
        try:
            from kafka import KafkaConsumer
            self.consumer = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP, group_id=MONITOR_GROUP,
                                          enable_auto_commit=False)
        except Exception as e:     # kafka-python absent ou Kafka injoignable : on continue sans monitoring
            print(f"[monitor] desactive ({e})", file=sys.stderr)
            self.consumer = None

    def onQueryStarted(self, event):
        pass

    def onQueryIdle(self, event):
        pass

    def onQueryTerminated(self, event):
        pass

    def onQueryProgress(self, event):
        p = event.progress
        if self.consumer is None or p.name != self.filter:
            return
        try:
            from kafka import TopicPartition
            from kafka.structs import OffsetAndMetadata
            for s in p.sources:
                end = json.loads(s.endOffset)
                for topic, parts in end.items():
                    offs = {}
                    for part, off in parts.items():
                        try:
                            offs[TopicPartition(topic, int(part))] = OffsetAndMetadata(int(off), "")
                        except TypeError:
                            offs[TopicPartition(topic, int(part))] = OffsetAndMetadata(int(off), "", -1)
                    self.consumer.commit(offs)
        except Exception as e:
            print(f"[monitor] commit impossible : {e}", file=sys.stderr)


def delta_upsert(spark, df, path, keys):
    """Ecriture idempotente dans une table Delta : creation au 1er batch, puis MERGE sur la cle.
    Rejouer deux fois le meme micro-batch donne le meme etat (cle -> valeurs identiques)."""
    from delta.tables import DeltaTable
    if not DeltaTable.isDeltaTable(spark, path):
        df.write.format("delta").mode("append").save(path)
        return
    cond = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    (DeltaTable.forPath(spark, path).alias("t").merge(df.alias("s"), cond)
        .whenMatchedUpdateAll().whenNotMatchedInsertAll().execute())
