"""Partie 5 - Verifications : Silver, Gold Delta (DESCRIBE HISTORY), offsets du checkpoint, preuve de reprise.

  python3 spark_jobs/partie5_verify.py                       # etat courant
  python3 spark_jobs/partie5_verify.py --snapshot avant      # + enregistre l'etat (output/restart_proof.json)
  python3 spark_jobs/partie5_verify.py --snapshot apres
  python3 spark_jobs/partie5_verify.py --compare avant apres # tableau de comparaison avant/apres redemarrage

S'execute en mode local (local[2]) : ne consomme aucun coeur du cluster, peut tourner pendant le pipeline.
"""
import argparse
import json
import os

from pyspark.sql import functions as F

from common import LAKE
from streaming_common import get_stream_spark, CKPT, KAFKA_BOOTSTRAP, TOPIC

ap = argparse.ArgumentParser()
ap.add_argument("--snapshot", default=None)
ap.add_argument("--compare", nargs=2, default=None)
ap.add_argument("--proof", default="/home/spark/work/output/restart_proof.json")
args = ap.parse_args()

if args.compare:
    d = json.load(open(args.proof))
    a, b = d[args.compare[0]], d[args.compare[1]]
    print(f"{'indicateur':<44}{args.compare[0]:>14}{args.compare[1]:>14}{'delta':>12}")
    for k in ("bronze_lignes", "bronze_offsets_somme", "silver_lignes", "silver_doublons_trip_status",
              "silver_offsets_somme", "gold_fenetres", "gold_trajets_total", "kafka_log_end_somme"):
        va, vb = a.get(k), b.get(k)
        print(f"{k:<44}{str(va):>14}{str(vb):>14}{(vb - va) if None not in (va, vb) else '':>12}")
    print("\nOffsets Silver avant :", a["silver_offsets"], "\nOffsets Silver apres :", b["silver_offsets"])
    raise SystemExit

spark = get_stream_spark("Pedali-Partie5-Verify", master="local[2]", extra_conf={"spark.sql.shuffle.partitions": "4"})
jvm = spark._jvm


def last_committed_offsets(ckpt):
    """Offsets du dernier micro-batch COMMITE d'une requete (dossiers commits/ et offsets/ du checkpoint)."""
    Path = jvm.org.apache.hadoop.fs.Path
    fs = Path(ckpt).getFileSystem(spark._jsc.hadoopConfiguration())
    if not fs.exists(Path(f"{ckpt}/commits")):
        return None, None
    ids = sorted(int(f.getPath().getName()) for f in fs.listStatus(Path(f"{ckpt}/commits"))
                 if f.getPath().getName().isdigit())
    if not ids:
        return None, None
    bid = ids[-1]
    lines = [r[0] for r in spark.read.text(f"{ckpt}/offsets/{bid}").collect()]
    offs = json.loads(lines[-1])[TOPIC]
    return bid, {int(k): int(v) for k, v in offs.items()}


snap = {}
print("=" * 78, "\nBRONZE (JSON brut) vs offsets du checkpoint\n", "=" * 78, sep="")
try:
    n_bronze = spark.read.text(f"{LAKE}/bronze/trips_raw").count()
except Exception:
    n_bronze = 0
bid, boffs = last_committed_offsets(f"{CKPT}/bronze")
print(f"lignes Bronze = {n_bronze} | dernier batch commite = {bid} | offsets = {boffs}")
snap.update(bronze_lignes=n_bronze, bronze_offsets_somme=sum(boffs.values()) if boffs else None)
if boffs:
    print("Bronze == somme des offsets ?", n_bronze == sum(boffs.values()),
          "(egalite attendue : aucune perte, aucun doublon dans la couche brute)")

print("\n", "=" * 78, "\nSILVER (dedoublonne, enrichi)\n", "=" * 78, sep="")
sv = spark.read.parquet(f"{LAKE}/silver/trips_clean")
n = sv.count()
dups = n - sv.dropDuplicates(["trip_id", "status"]).count()
print(f"lignes = {n} | doublons (trip_id, status) = {dups}")
sv.groupBy("city", "status").count().orderBy("city", "status").show(20, False)
sid, soffs = last_committed_offsets(f"{CKPT}/silver")
print(f"checkpoint Silver : dernier batch commite = {sid} | offsets = {soffs}")
snap.update(silver_lignes=n, silver_doublons_trip_status=dups,
            silver_offsets_somme=sum(soffs.values()) if soffs else None, silver_offsets=soffs)

print("\n", "=" * 78, "\nGOLD Delta : lecture batch + DESCRIBE HISTORY\n", "=" * 78, sep="")
G = f"{LAKE}/gold/kpi_city_10min"
gold = spark.read.format("delta").load(G)
gold.orderBy(F.desc("window_start"), "city").show(12, False)
agg = gold.agg(F.count("*").alias("f"), F.sum("nb_trajets").alias("t")).first()
print(f"fenetres = {agg['f']} | trajets ENDED cumules = {agg['t']}")
snap.update(gold_fenetres=agg["f"], gold_trajets_total=int(agg["t"] or 0))
spark.sql(f"DESCRIBE HISTORY delta.`{G}`").select("version", "timestamp", "operation", "operationMetrics") \
     .show(20, False)

try:
    from kafka import KafkaConsumer, TopicPartition
    c = KafkaConsumer(bootstrap_servers=KAFKA_BOOTSTRAP)
    tps = [TopicPartition(TOPIC, p) for p in c.partitions_for_topic(TOPIC)]
    end = {tp.partition: o for tp, o in c.end_offsets(tps).items()}
    print("Kafka LOG-END-OFFSET par partition :", end)
    snap["kafka_log_end_somme"] = sum(end.values())
except Exception as e:
    print("(offsets Kafka non lus :", e, ")")

if args.snapshot:
    os.makedirs(os.path.dirname(args.proof), exist_ok=True)
    d = json.load(open(args.proof)) if os.path.exists(args.proof) else {}
    d[args.snapshot] = snap
    json.dump(d, open(args.proof, "w"), indent=1)
    print(f"\n[snapshot '{args.snapshot}' enregistre dans {args.proof}]")
spark.stop()
