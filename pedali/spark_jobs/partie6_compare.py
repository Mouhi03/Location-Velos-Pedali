"""Partie 6 - etape 5 : comparaison GraphX (Scala/RDD) vs GraphFrames (PySpark/DataFrame) sur le meme graphe.
Prerequis : partie6_graphframes.py puis scripts/run_graphx.sh.   Usage : python3 spark_jobs/partie6_compare.py [--city Casablanca]"""
import argparse
import pandas as pd
from pyspark.sql import functions as F
from common import get_spark, LAKE

ap = argparse.ArgumentParser()
ap.add_argument("--city", default="Casablanca")
ap.add_argument("--out", default=f"{LAKE}/gold/graph_analysis")
a = ap.parse_args()
spark = get_spark("Pedali-Partie6-Compare", master="local[2]", extra_conf={"spark.sql.session.timeZone": "UTC"})
spark.sparkContext.setLogLevel("WARN")


def rd(t):
    return spark.read.parquet(f"{a.out}/result_type={t}")


def pdf(df):
    return pd.DataFrame([r.asDict() for r in df.collect()])


rows = []
for city in [a.city, "ALL_CITIES"]:
    flt = (lambda d: d.filter(F.col("city") == city)) if city != "ALL_CITIES" else (lambda d: d)
    dg, dx = pdf(flt(rd("degrees"))), pdf(flt(rd("graphx_degrees")))
    pg, px = pdf(flt(rd("pagerank_graphframes"))), pdf(flt(rd("graphx_pagerank")))
    d = dg.merge(dx, on="station_id", suffixes=("_gf", "_gx"))
    p = pg.merge(px, on="station_id", suffixes=("_gf", "_gx"))
    top = lambda df, c: set(df.sort_values(c, ascending=False).head(10).station_id)
    rows.append({"perimetre": city, "stations": len(d),
                 "ecart_max_inDegree": int((d.inDegree_gf - d.inDegree_gx).abs().max()),
                 "ecart_max_outDegree": int((d.outDegree_gf - d.outDegree_gx).abs().max()),
                 "ecart_max_pagerank": float((p.pagerank_gf - p.pagerank_gx).abs().max()),
                 "spearman_pagerank": float(p.pagerank_gf.corr(p.pagerank_gx, method="spearman")),
                 "top10_commun": len(top(p, "pagerank_gf") & top(p, "pagerank_gx"))})
print("\n== Degres et PageRank : GraphFrames vs GraphX ==")
print(pd.DataFrame(rows).to_string(index=False))

tg, tx = pdf(rd("timings_graphframes")), pdf(rd("graphx_timings"))
t = pd.concat([tg, tx])[["engine", "algo", "seconds", "nodes", "edges"]]
print("\n== Temps d'execution (s) ==")
print(t.pivot_table(index="algo", columns="engine", values="seconds").round(2).to_string())
print("\nNB : meme PageRank statique (20 iterations, resetProb 0.15) ; ni GraphX ni GraphFrames n'utilisent le poids des aretes.")
spark.stop()
