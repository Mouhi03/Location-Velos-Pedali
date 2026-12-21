"""Partie 4 - Structured Streaming depuis Kafka.

Prerequis : producer.py --mode kafka --rate 20 en cours d'execution.
Lancement  : docker exec -it jupyter python3 spark_jobs/partie4_streaming.py [--duration 180] [--reset]

Requetes demarrees en parallele (une SparkSession, ordonnanceur FAIR) :
  p4_console_raw   flux brut type -> console, outputMode append
  p4_bronze        JSON brut (valeur Kafka telle quelle) -> lake/bronze/trips_raw/ (checkpoint dedie)
  p4_counts        nombre de trajets par ville et statut -> console, outputMode complete
  p4_windowed      comptage par fenetre de 5 min + watermark 10 min -> console, outputMode update
  p4_late_probe    sonde : repere les evenements plus vieux que le watermark (exemple pour le rapport)
"""
import argparse
import time
from datetime import datetime, timedelta, timezone

from pyspark.sql import functions as F

from common import LAKE
from streaming_common import (get_stream_spark, read_kafka, parse_trips, reset_path, CKPT)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=0, help="arret apres N secondes (0 = jusqu'a Ctrl+C)")
ap.add_argument("--starting", default="earliest", choices=["earliest", "latest"])
ap.add_argument("--trigger", type=int, default=10, help="intervalle des micro-batches (s)")
ap.add_argument("--reset", action="store_true", help="supprime checkpoints et Bronze de la Partie 4")
args = ap.parse_args()

BRONZE = f"{LAKE}/bronze/trips_raw"
WM_DELAY_MIN = 10
TRG = f"{args.trigger} seconds"

spark = get_stream_spark("Pedali-Partie4-Streaming")
if args.reset:
    for p in (BRONZE, f"{CKPT}/bronze", f"{CKPT}/p4_probe"):
        reset_path(spark, p)

# ---------------------------------------------------------------- 1-2. source Kafka -> colonnes typees
raw = read_kafka(spark, args.starting)            # key, value (binaire), topic, partition, offset, timestamp...
parsed = parse_trips(raw)                         # from_json + schema de la Partie 3
print("Schema du flux type :")
parsed.printSchema()

# ---------------------------------------------------------------- 3. sink console, mode append
q_console = (parsed.select("trip_id", "city", "status", "vehicle_type", "duration_s", "price_mad", "event_time")
             .writeStream.queryName("p4_console_raw").format("console")
             .outputMode("append").option("numRows", 8).option("truncate", False)
             .trigger(processingTime=TRG).start())

# ---------------------------------------------------------------- 4. Bronze : JSON brut + checkpoint dedie
q_bronze = (raw.select(F.col("value").cast("string").alias("value"))
            .writeStream.queryName("p4_bronze").format("text")
            .option("path", BRONZE).option("checkpointLocation", f"{CKPT}/bronze")
            .outputMode("append").trigger(processingTime="20 seconds").start())

# ---------------------------------------------------------------- 5. agregation par ville et statut (complete)
q_counts = (parsed.groupBy("city", "status").count().orderBy("city", "status")
            .writeStream.queryName("p4_counts").format("console")
            .outputMode("complete").option("truncate", False)
            .trigger(processingTime=TRG).start())

# ---------------------------------------------------------------- 6. watermark de 10 minutes
windowed = (parsed.withWatermark("event_time", f"{WM_DELAY_MIN} minutes")
            .groupBy(F.window("event_time", "5 minutes"), "city").count())
q_win = (windowed.writeStream.queryName("p4_windowed").format("console")
         .outputMode("update").option("truncate", False).option("numRows", 12)
         .trigger(processingTime=TRG).start())

# Sonde : reproduit le calcul du watermark (max event_time vu dans les batchs precedents - 10 min)
# pour montrer ce que devient un evenement en retard (extrait a coller dans le rapport).
state = {"max_ts": None}


WIN_S = 300     # fenetres de 5 minutes du flux p4_windowed


def probe(df, batch_id):
    st = df.agg(F.max("event_time").alias("mx"), F.count("*").alias("n")).first()
    if not st["n"]:
        return
    prev = state["max_ts"]
    if prev is not None:
        wm = prev - timedelta(minutes=WM_DELAY_MIN)
        wm_s = int(wm.replace(tzinfo=timezone.utc).timestamp())
        # un evenement est ecarte si la FIN de sa fenetre est <= watermark (la fenetre est deja fermee)
        win_end = (F.floor(F.col("event_time").cast("long") / WIN_S) + 1) * WIN_S
        late = df.filter(F.col("event_time") < F.lit(prev)).withColumn("win_end_s", win_end)
        dropped = late.filter(F.col("win_end_s") <= F.lit(wm_s))
        n_late, n_drop = late.count(), dropped.count()
        print(f"\n[WATERMARK] batch {batch_id} | max(event_time) des batchs precedents = {prev:%H:%M:%S} "
              f"| watermark = {wm:%H:%M:%S} | evenements du batch : {st['n']} "
              f"| en retard mais acceptes : {n_late - n_drop} | ecartes (fenetre fermee) : {n_drop}")
        for r in dropped.orderBy("event_time").limit(2).collect():
            delay = prev - r["event_time"]
            we = datetime.fromtimestamp(r["win_end_s"], tz=timezone.utc)
            print(f"   EXEMPLE trip {r['trip_id']} ({r['status']}, {r['city']}) event_time={r['event_time']:%H:%M:%S} "
                  f"retard={int(delay.total_seconds() // 60)} min {int(delay.total_seconds() % 60)} s : sa fenetre "
                  f"se terminait a {we:%H:%M:%S} <= watermark {wm:%H:%M:%S} -> fenetre fermee, evenement ECARTE de "
                  f"l'agregat (il reste dans le Bronze et dans le flux brut).")
    state["max_ts"] = st["mx"] if prev is None or st["mx"] > prev else prev


q_probe = (parsed.writeStream.queryName("p4_late_probe").foreachBatch(probe)
           .option("checkpointLocation", f"{CKPT}/p4_probe").trigger(processingTime=TRG).start())

# ---------------------------------------------------------------- boucle de supervision
t_end = time.time() + args.duration if args.duration else None
print("\nRequetes actives :", [q.name for q in spark.streams.active])
print("Spark UI : http://localhost:4040 (onglet Structured Streaming)   -   Ctrl+C pour arreter\n")
try:
    while spark.streams.active and (t_end is None or time.time() < t_end):
        spark.streams.awaitAnyTermination(20)
        lp = q_win.lastProgress
        if lp:
            print(f"[progress] p4_windowed batch={lp['batchId']} lignes/s entree={lp.get('inputRowsPerSecond', 0):.1f} "
                  f"traitement={lp.get('processedRowsPerSecond', 0):.1f} eventTime={lp.get('eventTime')}")
except KeyboardInterrupt:
    pass
finally:
    for q in spark.streams.active:
        q.stop()
    spark.stop()
