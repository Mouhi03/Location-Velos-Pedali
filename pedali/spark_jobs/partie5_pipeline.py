"""Partie 5 - Pipeline de production Spark-Kafka (Bronze -> Silver -> Gold).

    producer.py -> Kafka(trips) -+-> [bronze]   JSON brut                       -> lake/bronze/trips_raw/ (Parquet non, texte JSON)
                                 +-> [silver]   dedup + enrichissement stations -> lake/silver/trips_clean/  (Parquet, city/date)
                                 +-> [gold]     fenetre tumbling 10 min          -> lake/gold/kpi_city_10min/ (Delta, MERGE)
                                 +-> [sliding]  fenetre glissante 10/5 min       -> lake/gold/kpi_city_sliding/ (Delta, MERGE)
                                 +-> [sessions] session_window 5 min par user    -> lake/gold/user_sessions/ (Parquet, append)

Lancement : docker exec -it jupyter python3 spark_jobs/partie5_pipeline.py [--duration 600]
Arret propre : Ctrl+C. Redemarrage : relancer la meme commande SANS --reset -> reprise au checkpoint.
"""
import argparse
import csv
import os
import time

from pyspark.sql import functions as F

from common import LAKE
from streaming_common import (get_stream_spark, read_kafka, parse_trips, read_stations, trip_band,
                              reset_path, delta_upsert, OffsetMonitor, CKPT)

ap = argparse.ArgumentParser()
ap.add_argument("--duration", type=int, default=0, help="arret apres N secondes (0 = jusqu'a Ctrl+C)")
ap.add_argument("--starting", default="earliest", choices=["earliest", "latest"],
                help="utilise seulement au PREMIER demarrage ; ensuite le checkpoint fait foi")
ap.add_argument("--queries", default="bronze,silver,gold,sliding,sessions")
ap.add_argument("--dedup", default="within", choices=["within", "plain"],
                help="within = dropDuplicatesWithinWatermark (etat borne) ; plain = dropDuplicates([trip_id,status])")
ap.add_argument("--max-per-trigger", type=int, default=0, help="limite d'offsets par micro-batch (0 = illimite)")
ap.add_argument("--console-sessions", action="store_true", help="affiche aussi les sessions (update) en console")
ap.add_argument("--reset", action="store_true", help="SUPPRIME checkpoints et sorties Silver/Gold (repart de zero)")
ap.add_argument("--metrics", default="/home/spark/work/output/stream_metrics.csv")
args = ap.parse_args()
want = set(args.queries.split(","))

BRONZE, SILVER = f"{LAKE}/bronze/trips_raw", f"{LAKE}/silver/trips_clean"
GOLD_10, GOLD_SLIDE, SESSIONS = (f"{LAKE}/gold/kpi_city_10min", f"{LAKE}/gold/kpi_city_sliding",
                                 f"{LAKE}/gold/user_sessions")

spark = get_stream_spark("Pedali-Partie5-Pipeline")
if args.reset:
    for p in (BRONZE, SILVER, GOLD_10, GOLD_SLIDE, SESSIONS, CKPT):
        reset_path(spark, p)

# ------------------------------------------------------------------ source, nettoyage, dedoublonnage
raw = read_kafka(spark, args.starting, args.max_per_trigger or None)
parsed = parse_trips(raw)
clean = (parsed.filter("trip_id IS NOT NULL AND status IS NOT NULL AND event_time IS NOT NULL")
               .withWatermark("event_time", "10 minutes"))
if args.dedup == "within":
    dedup = clean.dropDuplicatesWithinWatermark(["trip_id", "status"])   # Spark 3.5 : etat purge avec le watermark
else:
    dedup = clean.dropDuplicates(["trip_id", "status"])                  # litteral du sujet (etat non purge)

# ------------------------------------------------------------------ enrichissement stream-static
stations = read_stations(spark).select("station_id", "district", "zone_type", "capacity")
enriched = (dedup.join(F.broadcast(stations), dedup.start_station == stations.station_id, "left")
                 .drop("station_id")
                 .withColumn("trip_band", trip_band(F.col("duration_s")))
                 .withColumn("date", F.to_date("event_time")))

queries = []

# ------------------------------------------------------------------ Bronze (meme checkpoint que la Partie 4)
if "bronze" in want:
    queries.append(raw.select(F.col("value").cast("string").alias("value"))
                   .writeStream.queryName("bronze").format("text").option("path", BRONZE)
                   .option("checkpointLocation", f"{CKPT}/bronze").outputMode("append")
                   .trigger(processingTime="20 seconds").start())

# ------------------------------------------------------------------ Silver : Parquet partitionne par city et date
if "silver" in want:
    queries.append(enriched.writeStream.queryName("silver").format("parquet").option("path", SILVER)
                   .option("checkpointLocation", f"{CKPT}/silver").partitionBy("city", "date")
                   .outputMode("append").trigger(processingTime="30 seconds").start())

# ------------------------------------------------------------------ Gold : tumbling 10 min -> Delta (MERGE idempotent)
if "gold" in want:
    tumbling = (enriched.filter(F.col("status") == "ENDED")
                .groupBy(F.window("event_time", "10 minutes").alias("w"), "city")
                .agg(F.count("*").alias("nb_trajets"), F.round(F.sum("price_mad"), 2).alias("ca_mad"),
                     F.round(F.avg("duration_s"), 1).alias("duree_moy_s"))
                .select("city", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                        "nb_trajets", "ca_mad", "duree_moy_s"))
    queries.append(tumbling.writeStream.queryName("gold").outputMode("update")
                   .foreachBatch(lambda df, i: delta_upsert(spark, df, GOLD_10, ["city", "window_start"]))
                   .option("checkpointLocation", f"{CKPT}/gold_kpi_city_10min")
                   .trigger(processingTime="20 seconds").start())

# ------------------------------------------------------------------ fenetre glissante : taux de pannes / annulations
if "sliding" in want:
    def cnt(st):
        return F.sum(F.when(F.col("status") == st, 1).otherwise(0))
    sliding = (enriched.groupBy(F.window("event_time", "10 minutes", "5 minutes").alias("w"), "city")
               .agg(F.count("*").alias("total_events"), cnt("FAULT_REPORTED").alias("nb_pannes"),
                    cnt("CANCELLED").alias("nb_annulations"))
               .select("city", F.col("w.start").alias("window_start"), F.col("w.end").alias("window_end"),
                       "total_events", "nb_pannes", "nb_annulations",
                       F.round(F.col("nb_pannes") / F.col("total_events"), 4).alias("taux_pannes"),
                       F.round(F.col("nb_annulations") / F.col("total_events"), 4).alias("taux_annulation")))
    queries.append(sliding.writeStream.queryName("sliding").outputMode("update")
                   .foreachBatch(lambda df, i: delta_upsert(spark, df, GOLD_SLIDE, ["city", "window_start"]))
                   .option("checkpointLocation", f"{CKPT}/gold_kpi_city_sliding")
                   .trigger(processingTime="20 seconds").start())

# ------------------------------------------------------------------ sessions par utilisateur (inactivite 5 min)
if "sessions" in want:
    sessions = (enriched.groupBy("user_id", F.session_window("event_time", "5 minutes").alias("s"))
                .agg(F.min("event_time").alias("session_start"), F.max("event_time").alias("last_event"),
                     F.sum(F.when(F.col("status") == "ENDED", 1).otherwise(0)).alias("nb_trajets"),
                     F.count("*").alias("nb_evenements"), F.first("city").alias("city"))
                .select("user_id", "city", "session_start", "last_event",
                        (F.unix_timestamp("last_event") - F.unix_timestamp("session_start")).alias("duree_session_s"),
                        "nb_trajets", "nb_evenements"))
    queries.append(sessions.writeStream.queryName("sessions").format("parquet").option("path", SESSIONS)
                   .option("checkpointLocation", f"{CKPT}/gold_user_sessions").partitionBy("city")
                   .outputMode("append").trigger(processingTime="30 seconds").start())
    if args.console_sessions:
        queries.append(sessions.filter("nb_trajets >= 2").writeStream.queryName("sessions_console")
                       .format("console").outputMode("update").option("truncate", False)
                       .trigger(processingTime="20 seconds").start())

if "silver" in want:
    spark.streams.addListener(OffsetMonitor("silver"))   # recopie les offsets dans le groupe Kafka pedali-monitor

# ------------------------------------------------------------------ supervision + metriques (debit / latence)
os.makedirs(os.path.dirname(args.metrics), exist_ok=True)
new_file = not os.path.exists(args.metrics)
mf = open(args.metrics, "a", newline="")
mw = csv.writer(mf)
if new_file:
    mw.writerow(["ts", "query", "batch", "input_rows", "input_rps", "processed_rps", "trigger_ms", "wm"])

print("\nRequetes actives :", sorted(q.name for q in spark.streams.active))
print("Checkpoints :", CKPT, "| Spark UI : http://localhost:4040/StreamingQuery/")
t_end = time.time() + args.duration if args.duration else None
try:
    while spark.streams.active and (t_end is None or time.time() < t_end):
        spark.streams.awaitAnyTermination(30)
        for q in spark.streams.active:
            p = q.lastProgress
            if p:
                wm = (p.get("eventTime") or {}).get("watermark", "")
                mw.writerow([p["timestamp"], q.name, p["batchId"], p["numInputRows"],
                             round(p.get("inputRowsPerSecond") or 0, 1), round(p.get("processedRowsPerSecond") or 0, 1),
                             p["durationMs"].get("triggerExecution", ""), wm])
                print(f"[{q.name:<8}] batch={p['batchId']:<4} lignes={p['numInputRows']:<6} "
                      f"entree={p.get('inputRowsPerSecond') or 0:>7.1f}/s traitement={p.get('processedRowsPerSecond') or 0:>7.1f}/s "
                      f"batch={p['durationMs'].get('triggerExecution', 0):>6} ms watermark={wm}")
        mf.flush()
except KeyboardInterrupt:
    print("\nArret demande : fin du micro-batch en cours puis arret propre (checkpoint conserve)...")
finally:
    for q in spark.streams.active:
        q.stop()
    mf.close()
    spark.stop()
