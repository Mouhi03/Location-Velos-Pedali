"""Partie 2 - Traitement batch avec SparkCore (RDD) sur trips_history.jsonl."""
import json
import sys
from common import get_spark, timer, LAKE

PATH = next((a for a in sys.argv[1:] if not a.startswith("--")),
            f"{LAKE}/bronze/history/trips_history.jsonl")
DEDUP = "--no-dedup" not in sys.argv     # doublons ~2 % : meme (trip_id, status)
NOPAUSE = "--no-pause" in sys.argv

spark = get_spark("Pedali-Partie2-RDD")
sc = spark.sparkContext
sc.setLogLevel("WARN")
times = {}

# 1. Chargement + parsing (les lignes invalides sont ecartees et comptees)
bad = sc.accumulator(0)

def parse(line):
    try:
        return [json.loads(line)]
    except Exception:
        bad.add(1)
        return []

with timer("RDD chargement+parse (count)", times):
    trips = sc.textFile(PATH).flatMap(parse)
    total = trips.count()
print(f"Lignes parsees: {total} | lignes invalides: {bad.value}")

# 2. Filtre ENDED
ended = trips.filter(lambda t: t.get("status") == "ENDED")

# (qualite) dedoublonnage sur (trip_id, status) : reduceByKey -> shuffle supplementaire
if DEDUP:
    ended = (ended.map(lambda t: ((t["trip_id"], t["status"]), t))
                  .reduceByKey(lambda a, b: a).values())
ended.cache()

with timer("RDD nb trajets ENDED", times):
    n_ended = ended.count()
print("Trajets ENDED", "(apres dedup)" if DEDUP else "", ":", n_ended)

# 3. Chiffre d'affaires par ville : map + reduceByKey
with timer("RDD CA par ville", times):
    revenue = (ended.map(lambda t: (t["city"], float(t["price_mad"] or 0.0)))
                    .reduceByKey(lambda a, b: a + b)
                    .sortBy(lambda kv: -kv[1]).collect())
print("\n== Chiffre d'affaires par ville (MAD) ==")
for city, ca in revenue:
    print(f"{city:<12} {ca:>14,.2f}")

# 4. Duree moyenne par (ville, type de vehicule) : (somme, nombre) en un seul passage
with timer("RDD duree moyenne par ville/type", times):
    avg = (ended.map(lambda t: ((t["city"], t["vehicle_type"]), (float(t["duration_s"] or 0), 1)))
                .aggregateByKey((0.0, 0),
                                lambda acc, v: (acc[0] + v[0], acc[1] + v[1]),
                                lambda a, b: (a[0] + b[0], a[1] + b[1]))
                .mapValues(lambda s: (s[0] / s[1] / 60.0, s[1]))
                .sortByKey().collect())
print("\n== Duree moyenne (min) par ville et type de vehicule ==")
for (city, vt), (m, n) in avg:
    print(f"{city:<12} {vt:<8} {m:>7.2f} min  ({n} trajets)")

# 5. Top 5 des stations de depart
with timer("RDD top 5 stations de depart", times):
    top5 = (ended.map(lambda t: (t["start_station"], 1))
                 .reduceByKey(lambda a, b: a + b)
                 .takeOrdered(5, key=lambda kv: -kv[1]))
print("\n== Top 5 stations de depart ==")
for st, n in top5:
    print(f"{st:<12} {n}")

# 6. Lineage
rdd_ca = ended.map(lambda t: (t["city"], float(t["price_mad"] or 0.0))).reduceByKey(lambda a, b: a + b)
print("\n== Lineage (toDebugString) ==")
print(rdd_ca.toDebugString().decode("utf-8"))
print("Nombre de partitions du RDD final :", rdd_ca.getNumPartitions())

print("\n== Resume des temps ==")
for k, v in times.items():
    print(f"{k:<40}{v:>8.2f} s")
if not NOPAUSE:
    print("\nSpark UI : http://localhost:4040 (onglets Jobs / Stages / DAG Visualization)")
    input("Entree pour fermer la session (le temps de faire les captures Spark UI)...")
spark.stop()
