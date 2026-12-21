"""Partie 6 - Graphe stations-trajets avec GraphFrames (PySpark).

Etapes du sujet : 1 preparation sommets/aretes (+ periodes, boucles a part, aretes orphelines)
                  2 GraphFrame + controles          3 motifs find(), degres ponderes, solde net par periode
                  6 recommandation de reequilibrage 7 exports Parquet lake/gold/graph_analysis/

Entrees  : couche Silver (par defaut lake/silver/trips_clean ; sinon --source s3a://lake/silver/trips_history)
Sorties  : lake/gold/graph_input/{vertices,edges,edges_period,loops,landmarks}   (lus ensuite par GraphX/Scala)
           lake/gold/graph_analysis/result_type=<type>/city=<ville>/            (partitionne par type et ville)
Lancement: docker exec -it jupyter python3 spark_jobs/partie6_graphframes.py [--source ...]
"""
import argparse
import json
import math
import os
import time
from contextlib import contextmanager

import pandas as pd
from pyspark.sql import functions as F, Window

from common import get_spark, LAKE
from streaming_common import STATIONS_SCHEMA

ap = argparse.ArgumentParser()
ap.add_argument("--source", default=f"{LAKE}/silver/trips_clean")
ap.add_argument("--stations", default=f"{LAKE}/bronze/ref/stations.json")
ap.add_argument("--out", default=f"{LAKE}/gold/graph_analysis")
ap.add_argument("--inp", default=f"{LAKE}/gold/graph_input")
# ---- seuils explicites de la recommandation de reequilibrage (etape 6) ----
ap.add_argument("--t-bal", type=float, default=0.25,
                help="|solde net par jour et par periode| / capacite au-dela duquel une station est a reequilibrer")
ap.add_argument("--pr-pct", type=float, default=0.75,
                help="percentile (par ville) du PageRank au-dela duquel la station est 'strategique' : seuil t-bal divise par 2")
ap.add_argument("--corridor-pct", type=float, default=0.95, help="percentile (par ville) du nb de trajets definissant un corridor")
ap.add_argument("--loop-min", type=int, default=0, help="nb min de trajets par arete d'une boucle (0 = auto : P95, min 3)")
ap.add_argument("--max-sinks", type=int, default=3, help="nb max de stations a delester par station a approvisionner")
ap.add_argument("--pr-iter", type=int, default=20)
args = ap.parse_args()

extra = {"spark.sql.shuffle.partitions": "8", "spark.sql.session.timeZone": "UTC"}
if os.getenv("GRAPHFRAMES_PACKAGES"):      # secours : resolution Maven a l'execution si le JAR n'est pas dans l'image
    extra["spark.jars.packages"] = os.environ["GRAPHFRAMES_PACKAGES"]
spark = get_spark("Pedali-Partie6-GraphFrames", extra_conf=extra)
spark.sparkContext.setLogLevel("WARN")
spark.sparkContext.setCheckpointDir(f"{LAKE}/checkpoints/graphframes")
from graphframes import GraphFrame   # noqa: E402  (apres creation de la session : JAR present)

TIMINGS = []


@contextmanager
def timed(algo, **meta):
    t0 = time.perf_counter()
    yield
    dt = time.perf_counter() - t0
    TIMINGS.append({"engine": "GraphFrames", "algo": algo, "seconds": round(dt, 3), **meta})
    print(f"[TEMPS] GraphFrames {algo}: {dt:.2f} s")


def save(df, rtype):
    """Ecrit un resultat dans graph_analysis/result_type=<rtype>/city=<ville>/ (Parquet)."""
    (df.write.mode("overwrite").partitionBy("city").parquet(f"{args.out}/result_type={rtype}"))
    print(f"[gold] result_type={rtype}: {df.count()} lignes")


PERIODS = ["matin", "journee", "soir"]


def to_pd(df):
    """DataFrame Spark (petit) -> pandas sans passer par Arrow/conversion Spark (evite les incompatibilites de version)."""
    return pd.DataFrame([r.asDict() for r in df.collect()])
# ====================================================================================== 1. preparation
print("=" * 80, f"\n1. Preparation depuis {args.source}\n", "=" * 80, sep="")
trips = spark.read.parquet(args.source)
h = F.hour("event_time")
ended = (trips.filter((F.col("status") == "ENDED") & F.col("start_station").isNotNull() & F.col("end_station").isNotNull())
         .select("trip_id", "start_station", "end_station", "city", "duration_s", "distance_km", "price_mad", "event_time")
         .dropDuplicates(["trip_id"])
         .withColumn("period", F.when((h >= 5) & (h < 11), "matin").when((h >= 11) & (h < 17), "journee").otherwise("soir"))
         .withColumn("day", F.to_date("event_time")).cache())
n_trips = ended.count()
n_days = max(ended.select("day").distinct().count(), 1)
span_h = ended.agg((F.max("event_time").cast("long") - F.min("event_time").cast("long")) / 3600).first()[0] or 0
print(f"trajets ENDED : {n_trips} | jours distincts : {n_days} | etendue : {span_h:.1f} h")
if n_trips == 0:
    raise SystemExit("Aucun trajet ENDED dans la source : lancer d'abord la Partie 5 (ou --source silver/trips_history).")

ref = (spark.read.schema(STATIONS_SCHEMA).option("multiLine", "true").json(args.stations)
       .select(F.col("station_id").alias("id"), "name", "city", "district", "zone_type", "capacity", "latitude", "longitude"))
ids = ref.select("id")
orph_src = ended.join(ids, ended.start_station == ids.id, "left_anti").count()
orph_dst = ended.join(ids, ended.end_station == ids.id, "left_anti").count()
valid = (ended.join(ids.withColumnRenamed("id", "_s"), ended.start_station == F.col("_s"), "left_semi"))
valid = valid.join(ids.withColumnRenamed("id", "_e"), valid.end_station == F.col("_e"), "left_semi")
print(f"aretes orphelines exclues : depart inconnu={orph_src}, arrivee inconnue={orph_dst}")

loops_df = (valid.filter(F.col("start_station") == F.col("end_station"))
            .groupBy(F.col("start_station").alias("id"), "city", "period")
            .agg(F.count("*").alias("n_trips"), F.round(F.avg("duration_s"), 1).alias("avg_duration_s")))
tg = valid.filter(F.col("start_station") != F.col("end_station"))

edges = (tg.groupBy(F.col("start_station").alias("src"), F.col("end_station").alias("dst"))
         .agg(F.count("*").alias("n_trips"), F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
              F.round(F.avg("distance_km"), 2).alias("avg_distance_km"), F.round(F.sum("price_mad"), 2).alias("ca_mad"),
              *[F.sum(F.when(F.col("period") == p, 1).otherwise(0)).alias(f"n_{p}") for p in PERIODS],
              F.first("city").alias("city")).cache())
edges_period = (tg.groupBy(F.col("start_station").alias("src"), F.col("end_station").alias("dst"), "period")
                .agg(F.count("*").alias("n_trips"), F.round(F.avg("duration_s"), 1).alias("avg_duration_s"),
                     F.round(F.avg("distance_km"), 2).alias("avg_distance_km"), F.first("city").alias("city")))
used = edges.select(F.col("src").alias("id")).union(edges.select(F.col("dst").alias("id"))).distinct()
vertices = ref.join(used, "id").cache()

# gare principale par ville = station de type gare la plus frequentee (sinon la plus frequentee tout court)
traffic = (edges.select(F.col("src").alias("id"), "n_trips").union(edges.select(F.col("dst").alias("id"), "n_trips"))
           .groupBy("id").agg(F.sum("n_trips").alias("trafic")))
vt = vertices.join(traffic, "id")
w = Window.partitionBy("city").orderBy(F.desc("is_gare"), F.desc("trafic"), "id")
landmarks = (vt.withColumn("is_gare", (F.col("zone_type") == "gare").cast("int"))
             .withColumn("rk", F.row_number().over(w)).filter("rk = 1").select("id", "city", "zone_type", "trafic"))
landmarks.show(truncate=False)

for name, df in (("vertices", vertices), ("edges", edges), ("edges_period", edges_period), ("loops", loops_df),
                 ("landmarks", landmarks)):
    df.write.mode("overwrite").parquet(f"{args.inp}/{name}")
print(f"[export] sommets/aretes/boucles/landmarks -> {args.inp}/  (a relire avec GraphX)")

# ====================================================================================== 2. GraphFrame
print("=" * 80, "\n2. GraphFrame et controles\n", "=" * 80, sep="")
g = GraphFrame(vertices, edges)
print("sommets par ville :"); g.vertices.groupBy("city").count().orderBy("city").show()
print("aretes par ville  :"); g.edges.groupBy("city").count().orderBy("city").show()
orph = g.edges.join(g.vertices.select(F.col("id").alias("_i")), g.edges.src == F.col("_i"), "left_anti").count() + \
       g.edges.join(g.vertices.select(F.col("id").alias("_i")), g.edges.dst == F.col("_i"), "left_anti").count()
print("aretes orphelines dans le GraphFrame :", orph, "(attendu : 0)")
print("boucles (depart = arrivee) traitees a part :", loops_df.agg(F.sum("n_trips")).first()[0] or 0, "trajets")
nV, nE = g.vertices.count(), g.edges.count()

# ====================================================================================== 3. motifs
print("=" * 80, "\n3. Motifs (find), degres, solde net\n", "=" * 80, sep="")
# 3a. allers-retours
with timed("find aller-retour", nodes=nV, edges=nE):
    rt = (g.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
          .select(F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"), F.col("a.city").alias("city"),
                  F.col("a.zone_type").alias("zone_a"), F.col("b.zone_type").alias("zone_b"),
                  F.col("e1.n_trips").alias("trips_a_vers_b"), F.col("e2.n_trips").alias("trips_b_vers_a"))
          .withColumn("trips_total", F.col("trips_a_vers_b") + F.col("trips_b_vers_a"))
          .withColumn("trips_min", F.least("trips_a_vers_b", "trips_b_vers_a")).cache())
    n_rt = rt.count()
print(f"allers-retours (paires de stations) : {n_rt}")
rt_top = rt.orderBy(F.desc("trips_min"), F.desc("trips_total")).limit(500)
rt_top.show(5, False)

# 3b. corridors tres frequentes : n_trips >= percentile par ville
pc = (edges.groupBy("city").agg(F.percentile_approx("n_trips", args.corridor_pct).alias("seuil_pct"))
      .withColumn("seuil_corridor", F.greatest(F.col("seuil_pct"), F.lit(5))))
corridors = (edges.join(pc, "city").filter(F.col("n_trips") >= F.col("seuil_corridor"))
             .select("city", "src", "dst", "n_trips", "n_matin", "n_journee", "n_soir", "avg_duration_s", "avg_distance_km",
                     "seuil_corridor"))
print("seuils de corridor par ville :"); pc.show()
print(f"corridors : {corridors.count()} (n_trips >= max(5, P{int(args.corridor_pct * 100)} de la ville))")
corridors.orderBy(F.desc("n_trips")).show(5, False)

# 3c. boucles de trois stations (sur le sous-graphe des corridors moderement frequentes)
loop_min = args.loop_min or max(3, int(edges.approxQuantile("n_trips", [0.95], 0.01)[0]))
print(f"boucles de 3 stations : aretes retenues si n_trips >= {loop_min}")
with timed("find boucle 3", nodes=nV, edges=nE):
    gl = GraphFrame(vertices, edges.filter(F.col("n_trips") >= loop_min))
    tri = (gl.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)")
           .filter("a.id < b.id AND a.id < c.id")          # chaque cycle oriente une seule fois
           .select(F.col("a.city").alias("city"), F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"),
                   F.col("c.id").alias("station_c"), F.col("a.zone_type").alias("zone_a"),
                   F.col("b.zone_type").alias("zone_b"), F.col("c.zone_type").alias("zone_c"),
                   F.col("e1.n_trips").alias("trips_ab"), F.col("e2.n_trips").alias("trips_bc"),
                   F.col("e3.n_trips").alias("trips_ca"))
           .withColumn("trips_min", F.least("trips_ab", "trips_bc", "trips_ca"))
           .withColumn("trips_total", F.col("trips_ab") + F.col("trips_bc") + F.col("trips_ca")).cache())
    n_tri = tri.count()
print(f"boucles de 3 stations : {n_tri}")
tri_top = tri.orderBy(F.desc("trips_min"), F.desc("trips_total")).limit(200)
tri_top.show(5, False)

# 3d. degres (structurels GraphFrames) et ponderes par le nombre de trajets
with timed("degrees", nodes=nV, edges=nE):
    deg = (g.vertices.select("id", "city", "zone_type", "capacity")
           .join(g.inDegrees, "id", "left").join(g.outDegrees, "id", "left").na.fill(0, ["inDegree", "outDegree"])
           .join(edges.groupBy(F.col("dst").alias("id")).agg(F.sum("n_trips").alias("in_trips")), "id", "left")
           .join(edges.groupBy(F.col("src").alias("id")).agg(F.sum("n_trips").alias("out_trips")), "id", "left")
           .na.fill(0, ["in_trips", "out_trips"]).withColumn("degree", F.col("inDegree") + F.col("outDegree"))
           .withColumn("trips_total", F.col("in_trips") + F.col("out_trips")).cache())
    deg.count()

# 3e. solde net par station et par periode : arrivees - departs
dep = edges_period.groupBy(F.col("src").alias("id"), "period").agg(F.sum("n_trips").alias("departs"))
arr = edges_period.groupBy(F.col("dst").alias("id"), "period").agg(F.sum("n_trips").alias("arrivees"))
grid = vertices.select("id", "city", "zone_type", "capacity", "latitude", "longitude").crossJoin(
    spark.createDataFrame([(p,) for p in PERIODS], ["period"]))
bal = (grid.join(dep, ["id", "period"], "left").join(arr, ["id", "period"], "left").na.fill(0, ["departs", "arrivees"])
       .withColumn("solde_net", F.col("arrivees") - F.col("departs"))
       .withColumn("solde_par_jour", F.round(F.col("solde_net") / F.lit(float(n_days)), 3))
       .withColumn("ratio_capacite", F.round(F.col("solde_par_jour") / F.greatest(F.col("capacity"), F.lit(1)), 4)).cache())
bal.count()
print("stations les plus deficitaires (solde net / capacite / jour) :")
bal.orderBy("ratio_capacite").select("id", "city", "zone_type", "period", "departs", "arrivees", "solde_net", "ratio_capacite").show(8, False)
print("stations les plus saturees :")
bal.orderBy(F.desc("ratio_capacite")).select("id", "city", "zone_type", "period", "departs", "arrivees", "solde_net", "ratio_capacite").show(8, False)

# ====================================================================================== algorithmes GraphFrames
with timed("staticPageRank", nodes=nV, edges=nE, iterations=args.pr_iter):
    pr = g.pageRank(resetProbability=0.15, maxIter=args.pr_iter).vertices.select("id", F.col("pagerank").alias("pagerank")).cache()
    pr.count()
with timed("connectedComponents", nodes=nV, edges=nE):
    cc = g.connectedComponents().select("id", F.col("component").cast("long").alias("component")).cache()
    cc.count()
with timed("shortestPaths", nodes=nV, edges=nE):
    lm = [r["id"] for r in landmarks.collect()]
    sp = g.shortestPaths(landmarks=lm).select("id", F.explode("distances").alias("landmark", "hops")).cache()
    sp.count()
print("PageRank - top 8 :"); pr.join(vertices.select("id", "city", "zone_type"), "id").orderBy(F.desc("pagerank")).show(8, False)
print("composantes connexes par ville :")
cc.join(vertices.select("id", "city"), "id").groupBy("city").agg(F.countDistinct("component").alias("composantes")).show()

# ====================================================================================== 6. reequilibrage
print("=" * 80, "\n6. Recommandation de reequilibrage\n", "=" * 80, sep="")
pr_city = pr.join(vertices.select("id", "city"), "id")
pr_thr = pr_city.groupBy("city").agg(F.percentile_approx("pagerank", args.pr_pct).alias("pr_seuil"))
station = (bal.groupBy("id", "city", "zone_type", "capacity")
           .pivot("period", PERIODS).agg(F.first("ratio_capacite")).cache())
station = (station.join(pr, "id").join(pr_thr, "city")
           .withColumn("strategique", F.col("pagerank") >= F.col("pr_seuil"))
           .withColumn("seuil_effectif", F.when(F.col("strategique"), F.lit(args.t_bal / 2)).otherwise(F.lit(args.t_bal))))
for p in PERIODS:
    station = station.withColumnRenamed(p, f"ratio_{p}")
n_def = sum(F.when(F.col(f"ratio_{p}") <= -F.col("seuil_effectif"), 1).otherwise(0) for p in PERIODS)
n_sur = sum(F.when(F.col(f"ratio_{p}") >= F.col("seuil_effectif"), 1).otherwise(0) for p in PERIODS)
worst = F.least(*[F.col(f"ratio_{p}") for p in PERIODS])
best = F.greatest(*[F.col(f"ratio_{p}") for p in PERIODS])
station = (station.withColumn("n_periodes_deficit", n_def).withColumn("n_periodes_surplus", n_sur)
           .withColumn("pire_ratio", worst).withColumn("meilleur_ratio", best)
           .withColumn("vidage_continu", F.col("n_periodes_deficit") == len(PERIODS))
           # action dominante = sens du plus fort desequilibre (|pire ratio| vs |meilleur ratio|)
           .withColumn("action", F.when((F.col("n_periodes_deficit") + F.col("n_periodes_surplus")) == 0, "OK")
                                  .when(F.abs(F.col("pire_ratio")) >= F.col("meilleur_ratio"), "REAPPROVISIONNER")
                                  .otherwise("DELESTER"))
           .withColumn("type_desequilibre",
                       F.when(F.col("vidage_continu"), "vidage_continu")
                        .when((F.col("n_periodes_deficit") > 0) & (F.col("n_periodes_surplus") > 0), "pendulaire")
                        .when(F.col("n_periodes_deficit") > 0, "deficit_ponctuel")
                        .when(F.col("n_periodes_surplus") > 0, "surplus_ponctuel").otherwise("equilibre"))
           # priorite : desequilibre max x (1 + centralite) x 2 si la station se vide en continu
           .withColumn("priorite", F.round(F.greatest(F.abs(F.col("pire_ratio")), F.col("meilleur_ratio"))
                                           * (1 + F.col("pagerank")) * F.when(F.col("vidage_continu"), 2.0).otherwise(1.0), 4))
           .cache())
station.filter("action != 'OK'").orderBy(F.desc("priorite")).select(
    "id", "city", "zone_type", "capacity", "ratio_matin", "ratio_journee", "ratio_soir", "pagerank", "strategique",
    "action", "type_desequilibre", "priorite").show(15, False)

# couples (station a delester) -> (station a approvisionner) : appariement glouton par ville et periode
bp = bal.select("id", "city", "zone_type", "capacity", "latitude", "longitude", "period", "solde_par_jour", "ratio_capacite") \
        .join(station.select("id", "seuil_effectif", "pagerank"), "id")
bp = to_pd(bp)
ep = to_pd(edges_period.select("src", "dst", "period", "n_trips"))
flow = {(r.src, r.dst, r.period): r.n_trips for r in ep.itertuples()}
corr_thr = {r["city"]: r["seuil_corridor"] for r in pc.collect()}


def hav(a, b):
    p1, p2 = math.radians(a.latitude), math.radians(b.latitude)
    dl = math.radians(b.longitude - a.longitude)
    x = math.sin((p2 - p1) / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * 6371 * math.asin(math.sqrt(x))


plan = []
for (city, period), d in bp.groupby(["city", "period"]):
    src_df = d[d.ratio_capacite <= -d.seuil_effectif].sort_values("ratio_capacite")           # se vident
    snk_df = d[d.ratio_capacite >= d.seuil_effectif].sort_values("ratio_capacite", ascending=False)  # saturent
    surplus = {r.id: r.solde_par_jour for r in snk_df.itertuples()}
    snk = {r.id: r for r in snk_df.itertuples()}
    for s in src_df.itertuples():
        need = -s.solde_par_jour
        cands = sorted((k for k, v in surplus.items() if v > 0),
                       key=lambda k: (-flow.get((s.id, k, period), 0), hav(s, snk[k])))
        for k in cands[: args.max_sinks]:
            if need <= 0:
                break
            q = min(need, surplus[k])
            nf = flow.get((s.id, k, period), 0)
            plan.append({"city": city, "period": period, "from_station": k, "to_station": s.id,
                         "zone_from": snk[k].zone_type, "zone_to": s.zone_type,
                         "vehicules_par_jour": float(round(q, 1)), "flux_naturel_to_vers_from": int(nf),
                         "sur_corridor": bool(nf >= corr_thr.get(city, 1e9)),
                         "distance_km": round(hav(s, snk[k]), 1),
                         "priorite": round(float(q) / max(float(s.capacity), 1.0) * (1 + float(s.pagerank)), 4)})
            surplus[k] -= q
            need -= q
PLAN_SCHEMA = ("city string, period string, from_station string, to_station string, zone_from string, zone_to string, "
               "vehicules_par_jour double, flux_naturel_to_vers_from long, sur_corridor boolean, distance_km double, "
               "priorite double")
plan_df = spark.createDataFrame([tuple(r[c.split()[0]] for c in PLAN_SCHEMA.split(", ")) for r in plan], PLAN_SCHEMA)
print(f"plan de rebalancement : {len(plan)} couples (de la station saturee 'from' vers la station vide 'to')")
plan_df.orderBy(F.desc("priorite")).show(12, False)

# ====================================================================================== 7. exports
print("=" * 80, "\n7. Exports Parquet (lake/gold/graph_analysis)\n", "=" * 80, sep="")
vcity = vertices.select("id", "city")
metrics = (deg.join(pr, "id").join(cc, "id").join(station.select("id", "ratio_matin", "ratio_journee", "ratio_soir",
           "action", "type_desequilibre", "vidage_continu", "strategique", "priorite"), "id")
           .withColumnRenamed("id", "station_id"))
save(metrics, "station_metrics")
save(deg.withColumnRenamed("id", "station_id"), "degrees")
save(pr.join(vcity, "id").withColumnRenamed("id", "station_id"), "pagerank_graphframes")
save(cc.join(vcity, "id").withColumnRenamed("id", "station_id"), "components_graphframes")
save(sp.join(vcity, "id").withColumnRenamed("id", "station_id"), "shortest_paths_graphframes")
save(bal.drop("latitude", "longitude").withColumnRenamed("id", "station_id"), "solde_net_periode")
save(corridors, "corridors")
save(rt_top, "motif_aller_retour")
save(tri_top, "motif_boucle3")
save(station.filter("action != 'OK'").withColumnRenamed("id", "station_id"), "rebalancing_stations")
save(plan_df, "rebalancing_plan")
kpi = (metrics.groupBy("city").agg(F.count("*").alias("nb_stations"),
                                   F.sum(F.when(F.col("action") == "REAPPROVISIONNER", 1).otherwise(0)).alias("nb_a_approvisionner"),
                                   F.sum(F.when(F.col("action") == "DELESTER", 1).otherwise(0)).alias("nb_a_delester"),
                                   F.sum(F.col("vidage_continu").cast("int")).alias("nb_vidage_continu"),
                                   F.max("pagerank").alias("pagerank_max"), F.round(F.avg("degree"), 2).alias("degre_moyen"))
       .join(edges.groupBy("city").agg(F.count("*").alias("nb_aretes"), F.sum("n_trips").alias("nb_trajets")), "city"))
save(kpi, "kpi_reseau")
tdf = spark.createDataFrame(
    [(t["engine"], t["algo"], float(t["seconds"]), int(t["nodes"]), int(t["edges"]), t.get("iterations")) for t in TIMINGS],
    "engine string, algo string, seconds double, nodes long, edges long, iterations int").withColumn("city", F.lit("ALL"))
save(tdf, "timings_graphframes")
params = {"source": args.source, "n_trips": n_trips, "n_jours": n_days, "t_bal": args.t_bal, "pr_pct": args.pr_pct,
          "corridor_pct": args.corridor_pct, "loop_min": loop_min, "periodes": "matin 05-11h, journee 11-17h, soir 17h-05h (UTC)",
          "aretes_orphelines": orph, "sommets": nV, "aretes": nE}
os.makedirs("/home/spark/work/output", exist_ok=True)
json.dump(params, open("/home/spark/work/output/graph_params.json", "w"), indent=1)
print("\nParametres :", json.dumps(params, ensure_ascii=False))
print("\n== Resume des temps GraphFrames ==")
for t in TIMINGS:
    print(f"{t['algo']:<28}{t['seconds']:>8.2f} s")
spark.stop()
