"""Generateur de secours (donnees synthetiques) si producer.py n'est pas disponible.
Usage : python gen_sample_data.py --n 50000 --out data/
Produit trips_history.jsonl (~5 % retards, ~2 % doublons) et stations.json (400 stations)."""
import argparse, json, random, os
from datetime import datetime, timedelta, timezone

CITIES = {"Casablanca": "CAS", "Rabat": "RAB", "Marrakech": "MAR", "Tanger": "TAN"}
ZONES = ["gare", "universite", "plage", "centre_affaires", "residentiel", "tourisme"]
ap = argparse.ArgumentParser(); ap.add_argument("--n", type=int, default=50000)
ap.add_argument("--out", default="data"); ap.add_argument("--seed", type=int, default=42)
a = ap.parse_args(); random.seed(a.seed); os.makedirs(a.out, exist_ok=True)

stations = []
for c, code in CITIES.items():
    for i in range(1, 101):
        stations.append({"station_id": f"S-{code}-{i:03d}", "name": f"Station {c} {i}", "city": c,
                         "district": f"Quartier {random.randint(1, 12)}", "zone_type": random.choice(ZONES),
                         "capacity": random.randint(10, 40),
                         "latitude": round(random.uniform(30, 36), 5), "longitude": round(random.uniform(-9, -5), 5)})
json.dump(stations, open(f"{a.out}/stations.json", "w"), ensure_ascii=False, indent=1)

by_city = {c: [s["station_id"] for s in stations if s["city"] == c] for c in CITIES}
t0 = datetime(2026, 11, 1, tzinfo=timezone.utc); rows = []
for k in range(a.n):
    city = random.choices(list(CITIES), weights=[4, 3, 2, 1])[0]
    s, e = random.sample(by_city[city], 2)
    vt = random.choice(["BIKE", "EBIKE", "SCOOTER"]); dur = int(random.lognormvariate(6.9, 0.6))
    km = round(dur / 3600 * random.uniform(10, 18), 1); ts = t0 + timedelta(seconds=random.randint(0, 14 * 86400))
    base = {"trip_id": f"T-{k:08d}", "user_id": f"U-{random.randint(1, 20000)}",
            "vehicle_id": f"V-{vt[:2]}-{random.randint(1, 1500):04d}", "vehicle_type": vt, "start_station": s,
            "city": city}
    def ev(status, end=False):
        late = random.random() < .05
        d = dict(base); d.update({"end_station": e if end else None, "status": status,
                 "duration_s": dur if end else None, "distance_km": km if end else None,
                 "battery_pct": random.randint(10, 100) if vt != "BIKE" else None,
                 "price_mad": round(3 + dur / 60 * random.uniform(0.8, 1.2), 2) if end else None,
                 "event_time": (ts - timedelta(seconds=random.randint(1, 900) if late else 0)).strftime("%Y-%m-%dT%H:%M:%SZ")})
        return d
    r = random.random()
    seq = [ev("RESERVED"), ev("UNLOCKED"), ev("ENDED", True)] if r < .9 else \
          [ev("RESERVED"), ev("CANCELLED")] if r < .96 else [ev("RESERVED"), ev("UNLOCKED"), ev("FAULT_REPORTED")]
    for x in seq:
        rows.append(x)
        if random.random() < .02: rows.append(dict(x))
random.shuffle(rows)
with open(f"{a.out}/trips_history.jsonl", "w") as f:
    for r in rows[: a.n]: f.write(json.dumps(r) + "\n")
print(f"{min(len(rows), a.n)} evenements, {len(stations)} stations -> {a.out}/")
