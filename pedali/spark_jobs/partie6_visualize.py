"""Partie 6 - etape 7 : visualisation du reseau d'une ville + metriques du tableau de bord.
Sorties dans output/ : reseau_<ville>.png (sommets ~ PageRank, aretes ~ nb de trajets), dashboard.html, dashboard_metrics.json.
Usage : python3 spark_jobs/partie6_visualize.py [--city Casablanca] [--layout spring|geo] [--min-trips 0]"""
import argparse, base64, html, io, json, os
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import networkx as nx
import pandas as pd
from common import get_spark, LAKE

ap = argparse.ArgumentParser()
ap.add_argument("--city", default="Casablanca")
ap.add_argument("--layout", default="spring", choices=["spring", "geo"], help="geo = latitude/longitude du referentiel")
ap.add_argument("--min-trips", type=int, default=0, help="0 = seuil du corridor de la ville")
ap.add_argument("--output", default=os.getenv("OUTPUT_DIR", "/home/spark/work/output"))
a = ap.parse_args()
os.makedirs(a.output, exist_ok=True)
OUT = f"{LAKE}/gold/graph_analysis"
spark = get_spark("Pedali-Partie6-Visu", master="local[2]", extra_conf={"spark.sql.session.timeZone": "UTC"})
spark.sparkContext.setLogLevel("WARN")
pdf = lambda path: pd.DataFrame([r.asDict() for r in spark.read.parquet(path).collect()])
st, kpi, plan = pdf(f"{OUT}/result_type=station_metrics"), pdf(f"{OUT}/result_type=kpi_reseau"), pdf(f"{OUT}/result_type=rebalancing_plan")
lst = pdf(f"{OUT}/result_type=rebalancing_stations")
ed, ver = pdf(f"{LAKE}/gold/graph_input/edges"), pdf(f"{LAKE}/gold/graph_input/vertices")
sc = pdf(f"{OUT}/result_type=scenario_check") if os.path.exists(f"{OUT}/result_type=scenario_check") or True else None
spark.stop()


def draw(city):
    s, e = st[st.city == city], ed[ed.city == city]
    thr = a.min_trips or max(5, int(e.n_trips.quantile(0.95)))
    e = e[e.n_trips >= thr]
    G = nx.DiGraph()
    for r in s.itertuples():
        G.add_node(r.station_id, pr=r.pagerank, action=r.action)
    for r in e.itertuples():
        G.add_edge(r.src, r.dst, w=r.n_trips)
    G.remove_nodes_from([n for n in list(G.nodes) if G.degree(n) == 0])      # on masque les stations sans corridor
    if a.layout == "geo":
        v = ver.set_index("id")
        pos = {n: (v.loc[n, "longitude"], v.loc[n, "latitude"]) for n in G.nodes}
    else:
        U = nx.Graph()
        U.add_nodes_from(G.nodes)
        for u, v_, d in G.edges(data=True):
            w_ = (U[u][v_]["w"] if U.has_edge(u, v_) else 0) + d["w"] ** 0.5
            U.add_edge(u, v_, w=w_)
        pos = nx.spring_layout(U, seed=7, k=2.5 / max(len(U), 1) ** 0.5, weight="w", iterations=300)
    col = {"REAPPROVISIONNER": "#d62728", "DELESTER": "#1f77b4", "OK": "#bbbbbb"}
    fig, ax = plt.subplots(figsize=(11, 8))
    ws = [G[u][v_]["w"] for u, v_ in G.edges]
    mx = max(ws) if ws else 1
    nx.draw_networkx_edges(G, pos, ax=ax, width=[0.3 + 6 * w / mx for w in ws], alpha=0.35, arrowsize=8, edge_color="#555")
    nx.draw_networkx_nodes(G, pos, ax=ax, node_size=[25 + 160 * G.nodes[n]["pr"] for n in G.nodes],
                           node_color=[col.get(G.nodes[n]["action"], "#bbb") for n in G.nodes], edgecolors="k", linewidths=0.4)
    top = s.sort_values("pagerank", ascending=False).head(8).station_id
    nx.draw_networkx_labels(G, pos, {n: n for n in top if n in G}, font_size=6, ax=ax)
    ax.set_title(f"Reseau Pedali.ma - {city} : sommets ~ PageRank, aretes ~ nb de trajets (>= {thr})\n"
                 "rouge = a reapprovisionner, bleu = a delester, gris = equilibre")
    ax.axis("off")
    buf = io.BytesIO(); fig.savefig(buf, format="png", dpi=130, bbox_inches="tight")
    fig.savefig(f"{a.output}/reseau_{city}.png", dpi=130, bbox_inches="tight"); plt.close(fig)
    return base64.b64encode(buf.getvalue()).decode()


img = draw(a.city)
tbl = lambda df, n=15: df.head(n).to_html(index=False, border=0, classes="t", float_format=lambda x: f"{x:.3f}")
page = f"""<!doctype html><meta charset=utf-8><title>Pedali.ma - tableau de bord reseau</title>
<style>body{{font-family:sans-serif;margin:24px}}.t{{border-collapse:collapse;font-size:12px}}.t td,.t th{{padding:3px 8px;border-bottom:1px solid #ddd}}</style>
<h1>Pedali.ma - analyse du reseau stations-trajets</h1>
<h2>Indicateurs par ville</h2>{tbl(kpi)}
<h2>Reseau de {html.escape(a.city)}</h2><img style="max-width:100%" src="data:image/png;base64,{img}">
<h2>Stations a reequilibrer (par priorite)</h2>{tbl(lst.sort_values("priorite", ascending=False)[["station_id","city","zone_type","action","type_desequilibre","ratio_matin","ratio_journee","ratio_soir","pagerank","priorite"]], 20)}
<h2>Plan camions : de la station saturee vers la station vide</h2>{tbl(plan.sort_values("priorite", ascending=False)[["city","period","from_station","to_station","vehicules_par_jour","sur_corridor","priorite"]], 20)}
<h2>Scenarios injectes retrouves</h2>{tbl(sc) if len(sc) else '<p>(lancer partie6_verify_scenarios.py)</p>'}"""
open(f"{a.output}/dashboard.html", "w", encoding="utf-8").write(page)
json.dump({"kpi_reseau": json.loads(kpi.to_json(orient="records")), "top_priorites": json.loads(
    lst.sort_values("priorite", ascending=False).head(20).to_json(orient="records")),
    "plan": json.loads(plan.sort_values("priorite", ascending=False).head(30).to_json(orient="records"))},
    open(f"{a.output}/dashboard_metrics.json", "w"), indent=1, ensure_ascii=False)
print("ecrit :", f"{a.output}/reseau_{a.city}.png", f"{a.output}/dashboard.html", f"{a.output}/dashboard_metrics.json")
