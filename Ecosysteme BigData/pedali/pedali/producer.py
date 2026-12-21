#!/usr/bin/env python3
"""producer.py - generateur d'evenements Pedali.ma (remplace le producer.py de l'enseignant s'il est absent).

Deux modes :
  --mode file  : ecrit un historique JSON Lines (par defaut data/trips_history_scenarios.jsonl)
  --mode kafka : publie en continu dans le topic Kafka `trips` (cle = trip_id, 3 partitions)

Simule volontairement des cas reels :
  * ~5 % d'evenements en retard (jusqu'a 15 min) et ~2 % de doublons (meme trip_id + meme status)
  * flux pendulaires : residentiel -> centre d'affaires le matin (6h-10h), sens inverse le soir (17h-20h)
  * une station qui se vide en continu (Casablanca) : beaucoup de departs, jamais d'arrivee
  * une boucle touristique A -> B -> C -> A a Marrakech (3 stations de type `tourisme`)
  * un vehicule qui accumule les signalements de panne (FAULT_REPORTED)
Les stations et scenarios sont tires de stations.json avec une graine fixe : la "verite terrain"
est ecrite dans data/scenarios_truth.json pour verifier la Partie 6.

Exemples :
  python producer.py --mode file  --n 120000 --days 14            # historique avec scenarios
  python producer.py --mode kafka --rate 20                       # Partie 4 (temps reel)
  python producer.py --mode kafka --rate 150 --sim-speed 720      # Partie 6 : 1 s reelle = 12 min simulees
Dans le conteneur Jupyter :  python producer.py --mode kafka --bootstrap kafka:29092 --rate 20
"""
import argparse, heapq, itertools, json, os, random, sys, time
from datetime import datetime, timedelta, timezone

FMT = "%Y-%m-%dT%H:%M:%SZ"
CITY_W = {"Casablanca": 4, "Rabat": 3, "Marrakech": 2, "Tanger": 1}
HOUR_W = [1, 1, 1, 1, 1, 2, 6, 10, 10, 6, 4, 5, 6, 5, 4, 5, 8, 10, 10, 6, 4, 3, 2, 1]  # profil horaire (UTC)
VT = {"BIKE": ("BI", .40), "EBIKE": ("EB", .40), "SCOOTER": ("SC", .20)}
FAULT_VEHICLE = "V-SC-0777"


def iso(dt):
    return dt.strftime(FMT)


class World:
    def __init__(self, stations_path, seed):
        self.rng = random.Random(seed)
        r = self.rng
        stations = json.load(open(stations_path, encoding="utf-8"))
        self.by_city = {}
        for s in sorted(stations, key=lambda s: s["station_id"]):
            self.by_city.setdefault(s["city"], []).append(s)
        self.cities = [c for c in CITY_W if c in self.by_city]
        self.zone = {s["station_id"]: s["zone_type"] for s in stations}
        # popularite par station (loi log-normale) -> reseau heterogene, hubs, PageRank interessant
        zf = {"gare": 2.0, "centre_affaires": 1.6, "universite": 1.3, "tourisme": 1.3, "plage": 1.0, "residentiel": 0.8}
        self.pop = {s["station_id"]: r.lognormvariate(0, 0.8) * zf.get(s["zone_type"], 1.0) for s in stations}
        # scenarios (verite terrain)
        cas = self.by_city.get("Casablanca", [])
        res = [s["station_id"] for s in cas if s["zone_type"] == "residentiel"] or [s["station_id"] for s in cas]
        self.drain = r.choice(res) if res else None
        mar = [s["station_id"] for s in self.by_city.get("Marrakech", []) if s["zone_type"] == "tourisme"]
        mar = mar or [s["station_id"] for s in self.by_city.get("Marrakech", [])]
        self.loop = r.sample(mar, 3) if len(mar) >= 3 else []
        self.cum = {}
        for c in self.cities:
            for excl_drain in (False, True):
                ids = [s["station_id"] for s in self.by_city[c] if not (excl_drain and s["station_id"] == self.drain)]
                self.cum[(c, excl_drain)] = (ids, list(itertools.accumulate(self.pop[i] for i in ids)))
        self.zone_ids = {c: {} for c in self.cities}
        for c in self.cities:
            for s in self.by_city[c]:
                self.zone_ids[c].setdefault(s["zone_type"], []).append(s["station_id"])
        self.power_users = [f"U-{r.randint(1, 20000)}" for _ in range(300)]

    def truth(self):
        return {"drain_station": self.drain, "tourist_loop": self.loop, "fault_vehicle": FAULT_VEHICLE,
                "commuter_flows": {"morning_utc": "06-10 residentiel -> centre_affaires",
                                   "evening_utc": "17-20 centre_affaires -> residentiel"}}

    def pick(self, city, drain_ok=False):
        ids, cum = self.cum[(city, not drain_ok)]
        return self.rng.choices(ids, cum_weights=cum)[0]


def build_trip(w, city, t0, hour, compress):
    """Retourne une liste de trajets (dict de specs) ; plusieurs si boucle touristique."""
    r = w.rng
    legs = None
    if city == "Marrakech" and w.loop and 10 <= hour < 18 and r.random() < 0.06:
        a, b, c = w.loop
        legs = [(a, b), (b, c), (c, a)]
    if legs:
        user = f"U-{r.randint(20001, 29999)}"
        gap = 3 if compress else 900
        return [dict(o=o, d=d, user=user, t=t0 + timedelta(seconds=i * gap), city=city, force_ok=True)
                for i, (o, d) in enumerate(legs)]
    # flux pendulaires
    ids = w.zone_ids[city]
    o = d = None
    if 6 <= hour < 10 and r.random() < 0.45 and ids.get("residentiel") and ids.get("centre_affaires"):
        o, d = r.choice(ids["residentiel"]), r.choice(ids["centre_affaires"])
    elif 17 <= hour < 20 and r.random() < 0.45 and ids.get("residentiel") and ids.get("centre_affaires"):
        o, d = r.choice(ids["centre_affaires"]), r.choice(ids["residentiel"])
    elif city == "Casablanca" and w.drain and r.random() < 0.035:
        o, d = w.drain, w.pick(city)        # la station se vide : departs seulement
    else:
        o = w.pick(city, drain_ok=True) if (city == "Casablanca") else w.pick(city)
        d = w.pick(city)
        if r.random() < 0.015 and o != w.drain:   # ~1,5 % de boucles sur place (depart = arrivee)
            d = o
        else:
            while d == o:
                d = w.pick(city)
    if d == w.drain:                         # la station qui se vide ne recoit jamais de vehicule
        d = w.pick(city)
        while d == o and o != w.drain:
            d = w.pick(city)
    user = r.choice(w.power_users) if r.random() < 0.30 else f"U-{r.randint(1, 20000)}"
    return [dict(o=o, d=d, user=user, t=t0, city=city)]


def events_for(w, spec, trip_no, compress, late_prob=0.05):
    """Cycle de vie d'un trajet -> liste (emit_ts, event_dict)."""
    r = w.rng
    fault_trip = r.random() < 0.004
    vt = r.choices(list(VT), weights=[v[1] for v in VT.values()])[0]
    vid = f"V-{VT[vt][0]}-{r.randint(1, 1500):04d}"
    if fault_trip:
        vt, vid = "SCOOTER", FAULT_VEHICLE
    dur = int(max(120, min(3600, r.lognormvariate(6.9, 0.6))))
    km = round(dur / 3600 * r.uniform(10, 18), 1)
    roll = r.random()
    outcome = "FAULT" if fault_trip else ("ENDED" if roll < .90 else "CANCELLED" if roll < .96 else "FAULT")
    if spec.get("force_ok"):
        outcome = "ENDED"
    tid = f"T-{trip_no:08d}"
    base = {"trip_id": tid, "user_id": spec["user"], "vehicle_id": vid, "vehicle_type": vt,
            "start_station": spec["o"], "city": spec["city"]}
    t = spec["t"]
    step = (1, 1) if compress else (r.randint(30, 240), dur)
    seq = [("RESERVED", t)]
    if outcome == "CANCELLED":
        seq.append(("CANCELLED", t + timedelta(seconds=1 if compress else r.randint(20, 120))))
    else:
        tu = t + timedelta(seconds=step[0])
        seq.append(("UNLOCKED", tu))
        seq.append(("ENDED" if outcome == "ENDED" else "FAULT_REPORTED", tu + timedelta(seconds=step[1])))
    out = []
    for status, ts in seq:
        ended = status == "ENDED"
        ev = dict(base)
        ev.update({"end_station": spec["d"] if ended else None, "status": status,
                   "duration_s": dur if ended else None, "distance_km": km if ended else None,
                   "battery_pct": (r.randint(10, 100) if vt != "BIKE" else None),
                   "price_mad": round(3 + dur / 60 * r.uniform(0.8, 1.2), 2) if ended else None})
        late = r.random() < late_prob
        ev_ts = ts - timedelta(seconds=r.randint(30, 900)) if late else ts
        ev["event_time"] = iso(ev_ts)
        out.append((ts, ev))
        if r.random() < 0.02:                     # doublon (meme trip_id + meme status)
            out.append((ts, dict(ev)))
    return out


def run_file(a, w):
    r = w.rng
    start = datetime.strptime(a.start, "%Y-%m-%d").replace(tzinfo=timezone.utc)
    rows, k = [], 0
    while len(rows) < a.n:
        city = r.choices(w.cities, weights=[CITY_W[c] for c in w.cities])[0]
        h = r.choices(range(24), weights=HOUR_W)[0]
        t0 = start + timedelta(days=r.randrange(a.days), hours=h, minutes=r.randrange(60), seconds=r.randrange(60))
        for spec in build_trip(w, city, t0, h, compress=False):
            k += 1
            rows.extend(ev for _, ev in events_for(w, spec, k, compress=False))
    r.shuffle(rows)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    with open(a.out, "w") as f:
        for ev in rows[: a.n]:
            f.write(json.dumps(ev) + "\n")
    print(f"{min(len(rows), a.n)} evenements -> {a.out}")


def run_kafka(a, w):
    from kafka import KafkaProducer   # pip install kafka-python
    prod = KafkaProducer(bootstrap_servers=a.bootstrap, key_serializer=lambda k: k.encode(),
                         value_serializer=lambda v: json.dumps(v).encode(), linger_ms=20, acks="all")
    r = w.rng
    real0 = time.monotonic()
    sim0 = datetime.strptime(a.sim_start, FMT).replace(tzinfo=timezone.utc) if a.sim_start else datetime.now(timezone.utc)

    def sim_now():
        return sim0 + timedelta(seconds=(time.monotonic() - real0) * a.sim_speed)

    heap, seq, sent, trip_no, budget, last, nxt = [], itertools.count(), 0, a.first_trip_id, 0.0, time.monotonic(), time.monotonic() + 5
    print(f"[producer] topic={a.topic} rate={a.rate}/s sim_speed={a.sim_speed} bootstrap={a.bootstrap}  (Ctrl+C pour arreter)")
    try:
        while True:
            now = time.monotonic()
            budget = min(budget + a.rate * (now - last), a.rate)
            last = now
            sn = sim_now()
            if a.duration and now - real0 > a.duration or (a.max_events and sent >= a.max_events):
                break
            while budget >= 1:
                if heap and heap[0][0] <= sn:
                    _, _, ev = heapq.heappop(heap)
                    prod.send(a.topic, key=ev["trip_id"], value=ev)
                    sent += 1
                    budget -= 1
                else:
                    city = r.choices(w.cities, weights=[CITY_W[c] for c in w.cities])[0]
                    for spec in build_trip(w, city, sn, sn.hour, compress=True):
                        trip_no += 1
                        for ts, ev in events_for(w, spec, trip_no, compress=True):
                            heapq.heappush(heap, (ts, next(seq), ev))
                    if not (heap and heap[0][0] <= sn):
                        break
            if now >= nxt:
                print(f"[producer] {sent} evenements publies | sim={iso(sn)} | file d'attente={len(heap)}")
                nxt = now + 5
            time.sleep(0.01)
    except KeyboardInterrupt:
        pass
    prod.flush()
    print(f"[producer] arret : {sent} evenements publies")


if __name__ == "__main__":
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--mode", choices=["file", "kafka"], required=True)
    ap.add_argument("--n", type=int, default=50000, help="[file] nombre d'evenements")
    ap.add_argument("--days", type=int, default=14, help="[file] etendue en jours")
    ap.add_argument("--start", default="2026-11-01", help="[file] premier jour (UTC)")
    ap.add_argument("--out", default="data/trips_history_scenarios.jsonl")
    ap.add_argument("--stations", default="data/stations.json")
    ap.add_argument("--truth", default="data/scenarios_truth.json")
    ap.add_argument("--seed", type=int, default=42)
    ap.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP", "localhost:9092"))
    ap.add_argument("--topic", default="trips")
    ap.add_argument("--rate", type=float, default=20, help="[kafka] evenements par seconde (reelle)")
    ap.add_argument("--sim-speed", type=float, default=1.0, help="[kafka] 1 s reelle = N s simulees (defaut 1 = temps reel)")
    ap.add_argument("--sim-start", default=None, help="[kafka] debut de l'horloge simulee, ex. 2026-11-16T05:00:00Z")
    ap.add_argument("--duration", type=float, default=0, help="[kafka] arret apres N secondes reelles")
    ap.add_argument("--max-events", type=int, default=0)
    ap.add_argument("--first-trip-id", type=int, default=1_000_000)
    a = ap.parse_args()
    if not os.path.exists(a.stations):
        sys.exit(f"stations introuvable : {a.stations} (lancer depuis la racine du projet ou passer --stations)")
    w = World(a.stations, a.seed)
    try:
        os.makedirs(os.path.dirname(os.path.abspath(a.truth)), exist_ok=True)
        json.dump(w.truth(), open(a.truth, "w"), indent=1)
    except OSError:
        pass
    print("[scenarios injectes]", json.dumps(w.truth()))
    run_file(a, w) if a.mode == "file" else run_kafka(a, w)
