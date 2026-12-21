"""Partie 6 - etape 6 : les scenarios injectes par producer.py sont-ils retrouves ?
Detection a l'aveugle depuis les resultats Gold ; comparaison a la verite terrain data/scenarios_truth.json si presente."""
import json, os, sys
import pandas as pd
from pyspark.sql import functions as F
from common import get_spark, LAKE

OUT = f"{LAKE}/gold/graph_analysis"
TRUTH = os.getenv("TRUTH", "/home/spark/work/data/scenarios_truth.json")
spark = get_spark("Pedali-Partie6-Scenarios", master="local[2]", extra_conf={"spark.sql.session.timeZone": "UTC"})
spark.sparkContext.setLogLevel("WARN")
rd = lambda t: pd.DataFrame([r.asDict() for r in spark.read.parquet(f"{OUT}/result_type={t}").collect()])
truth = json.load(open(TRUTH)) if os.path.exists(TRUTH) else {}
res = []

# 1. station qui se vide : deficit dans les 3 periodes, aucune arrivee, en tete de la liste a reapprovisionner
st = rd("station_metrics")
cand = st[st.vidage_continu == True].sort_values("priorite", ascending=False)
found = cand.station_id.iloc[0] if len(cand) else None
res.append(("Station qui se vide", found, truth.get("drain_station"),
            found is not None and (not truth or found == truth.get("drain_station")),
            f"{len(cand)} station(s) en deficit sur les 3 periodes"))

# 2. boucle touristique A->B->C->A (Marrakech) : triangle le plus fort
tri = rd("motif_boucle3")
tri = tri[tri.city == "Marrakech"].sort_values("trips_min", ascending=False)
loop = sorted([tri.iloc[0].station_a, tri.iloc[0].station_b, tri.iloc[0].station_c]) if len(tri) else None
tl = sorted(truth["tourist_loop"]) if truth.get("tourist_loop") else None
res.append(("Boucle touristique Marrakech", loop, tl, loop is not None and (tl is None or loop == tl),
            f"{int(tri.iloc[0].trips_min)} trajets sur chaque arete" if len(tri) else ""))

# 3. flux pendulaires : residentiel -> centre d'affaires le matin, sens inverse le soir
v = pd.DataFrame([r.asDict() for r in spark.read.parquet(f"{LAKE}/gold/graph_input/vertices").select("id", "zone_type").collect()])
ep = pd.DataFrame([r.asDict() for r in spark.read.parquet(f"{LAKE}/gold/graph_input/edges_period").collect()])
ep = ep.merge(v.rename(columns={"id": "src", "zone_type": "zs"}), on="src").merge(v.rename(columns={"id": "dst", "zone_type": "zd"}), on="dst")
def flow(p, a, b): return int(ep[(ep.period == p) & (ep.zs == a) & (ep.zd == b)].n_trips.sum())
rm, bm = flow("matin", "residentiel", "centre_affaires"), flow("matin", "centre_affaires", "residentiel")
rs, bs = flow("soir", "residentiel", "centre_affaires"), flow("soir", "centre_affaires", "residentiel")
ok = rm > 1.5 * bm and bs > 1.5 * rs
res.append(("Flux pendulaires", f"matin res->aff {rm} vs inverse {bm} ; soir aff->res {bs} vs inverse {rs}",
            "matin res->aff dominant, soir inverse", ok, f"ratios {rm / max(bm, 1):.1f} et {bs / max(rs, 1):.1f}"))

print("\n== Verification des scenarios injectes ==")
for name, got, exp, ok, note in res:
    print(f"[{'OK ' if ok else 'ECHEC'}] {name}\n      detecte : {got}\n      attendu : {exp}\n      {note}")
spark.createDataFrame([(n, str(g), str(e), bool(o), nt, "ALL") for n, g, e, o, nt in res],
                      "scenario string, detecte string, attendu string, retrouve boolean, note string, city string") \
     .write.mode("overwrite").partitionBy("city").parquet(f"{OUT}/result_type=scenario_check")
spark.stop()
sys.exit(0 if all(r[3] for r in res) else 1)
