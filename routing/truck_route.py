"""Perspective 3 : tournee du camion de reequilibrage (recherche heuristique).

Pour une ville, le camion part de la gare principale (depot), passe par les stations a reequilibrer et revient au depot.
  - quantite par station = solde net journalier x horizon (en jours), arrondi :
    solde > 0 (la station se remplit) -> le camion recupere des velos ; solde < 0 (elle se vide) -> il en depose
  - contrainte : la charge du camion reste entre 0 et sa capacite (sinon penalite)
  - distance a vol d'oiseau entre stations (formule de haversine)

Methodes comparees : plus proche voisin (glouton), descente 2-opt, recuit simule, recherche tabou.
Borne inferieure : arbre couvrant minimum (Prim) sur le depot et les stations, sans la contrainte de charge.

Usage : python routing/truck_route.py --city Casablanca
        python routing/truck_route.py --all
"""
import argparse
import json
import math
import random
import time
from pathlib import Path

import pandas as pd

ROOT = Path(__file__).resolve().parent.parent
DEPOTS = {"Casablanca": "S-CAS-066", "Marrakech": "S-MAR-014", "Rabat": "S-RAB-095", "Tanger": "S-TAN-082"}
PENALTY = 50.0


def distance_km(a, b):
    p = math.pi / 180
    h = 0.5 - math.cos((b[0] - a[0]) * p) / 2 + math.cos(a[0] * p) * math.cos(b[0] * p) * (1 - math.cos((b[1] - a[1]) * p)) / 2
    return 12742 * math.asin(math.sqrt(h))


def load_balances(trips_path, stations_path):
    stations = pd.DataFrame(json.loads(Path(stations_path).read_text(encoding="utf-8"))).set_index("station_id")
    trips = pd.read_json(trips_path, lines=True).drop_duplicates(["trip_id", "status"])
    ended = trips[(trips["status"] == "ENDED") & trips["end_station"].notna()].copy()
    days = pd.to_datetime(ended["event_time"]).dt.date.nunique()
    dep = ended.groupby("start_station").size().reindex(stations.index, fill_value=0)
    arr = ended.groupby("end_station").size().reindex(stations.index, fill_value=0)
    stations["solde_jour"] = (arr - dep) / days
    return stations


class Problem:
    def __init__(self, stations, city, horizon, capacity, start_load):
        depot = DEPOTS[city]
        city_st = stations[stations["city"] == city]
        qty = (city_st["solde_jour"] * horizon).round().astype(int)
        stops = qty[(qty != 0) & (qty.index != depot)]
        self.ids = [depot] + list(stops.index)
        self.qty = [0] + list(stops.values)
        coords = [(city_st.loc[i, "latitude"], city_st.loc[i, "longitude"]) for i in self.ids]
        self.d = [[distance_km(a, b) for b in coords] for a in coords]
        self.coords = coords
        self.capacity = capacity
        self.start_load = start_load
        self.n = len(self.ids) - 1

    def evaluate(self, route):
        dist, load, violation, prev = 0.0, self.start_load, 0, 0
        for s in route:
            dist += self.d[prev][s]
            load += self.qty[s]
            if load < 0:
                violation -= load
                load = 0
            elif load > self.capacity:
                violation += load - self.capacity
                load = self.capacity
            prev = s
        dist += self.d[prev][0]
        return dist, violation

    def cost(self, route):
        dist, violation = self.evaluate(route)
        return dist + PENALTY * violation

    def loads(self, route):
        load, out = self.start_load, []
        for s in route:
            load = min(self.capacity, max(0, load + self.qty[s]))
            out.append(load)
        return out


def nearest_neighbour(pb):
    todo, route, prev, load = set(range(1, pb.n + 1)), [], 0, pb.start_load
    while todo:
        feasible = [s for s in todo if 0 <= load + pb.qty[s] <= pb.capacity]
        nxt = min(feasible or todo, key=lambda s: pb.d[prev][s])
        route.append(nxt)
        load = min(pb.capacity, max(0, load + pb.qty[nxt]))
        todo.remove(nxt)
        prev = nxt
    return route


def two_opt(pb, route):
    best, best_cost, improved = route[:], pb.cost(route), True
    while improved:
        improved = False
        for i in range(len(best) - 1):
            for j in range(i + 1, len(best)):
                cand = best[:i] + best[i:j + 1][::-1] + best[j + 1:]
                c = pb.cost(cand)
                if c < best_cost - 1e-9:
                    best, best_cost, improved = cand, c, True
    return best


def neighbour(route, rng):
    r = route[:]
    i, j = sorted(rng.sample(range(len(r)), 2))
    if rng.random() < 0.5:
        r[i:j + 1] = r[i:j + 1][::-1]
    else:
        r[i], r[j] = r[j], r[i]
    return r


def simulated_annealing(pb, route, iterations=150000, t0=2.0, t_end=0.01, seed=42):
    rng = random.Random(seed)
    current, current_cost = route[:], pb.cost(route)
    best, best_cost = current[:], current_cost
    alpha = (t_end / t0) ** (1 / iterations)
    t = t0
    for _ in range(iterations):
        cand = neighbour(current, rng)
        c = pb.cost(cand)
        if c < current_cost or rng.random() < math.exp((current_cost - c) / t):
            current, current_cost = cand, c
            if c < best_cost:
                best, best_cost = cand[:], c
        t *= alpha
    return best


def tabu_search(pb, route, iterations=250, tenure=15):
    current, best = route[:], route[:]
    best_cost = pb.cost(best)
    tabu = {}
    for it in range(iterations):
        move, move_cost, move_route = None, float("inf"), None
        for i in range(len(current) - 1):
            for j in range(i + 1, len(current)):
                cand = current[:i] + current[i:j + 1][::-1] + current[j + 1:]
                c = pb.cost(cand)
                if (tabu.get((i, j), -1) < it or c < best_cost) and c < move_cost:
                    move, move_cost, move_route = (i, j), c, cand
        if move is None:
            break
        current = move_route
        tabu[move] = it + tenure
        if move_cost < best_cost:
            best, best_cost = current[:], move_cost
    return best


def mst_lower_bound(pb):
    n = pb.n + 1
    in_tree, key, total = [False] * n, [float("inf")] * n, 0.0
    key[0] = 0.0
    for _ in range(n):
        u = min((k, i) for i, k in enumerate(key) if not in_tree[i])[1]
        in_tree[u] = True
        total += key[u]
        for v in range(n):
            if not in_tree[v] and pb.d[u][v] < key[v]:
                key[v] = pb.d[u][v]
    return total


def solve(pb):
    results = {}
    t = time.time()
    greedy = nearest_neighbour(pb)
    results["plus proche voisin (glouton)"] = (greedy, time.time() - t)
    t = time.time()
    results["descente 2-opt"] = (two_opt(pb, greedy), time.time() - t)
    t = time.time()
    runs = [simulated_annealing(pb, greedy, seed=seed) for seed in range(5)]
    results["recuit simule (5 graines)"] = (min(runs, key=pb.cost), time.time() - t)
    t = time.time()
    results["recherche tabou"] = (tabu_search(pb, greedy), time.time() - t)
    return results


def report(pb, city, results):
    bound = mst_lower_bound(pb)
    print(f"\n== {city} : depot {pb.ids[0]}, {pb.n} stations a visiter, "
          f"{sum(q for q in pb.qty if q > 0)} velos a recuperer, {-sum(q for q in pb.qty if q < 0)} a deposer ==")
    print(f"{'methode':30s} {'distance':>10s} {'velos hors capacite':>20s} {'temps':>8s}")
    for name, (route, seconds) in results.items():
        dist, violation = pb.evaluate(route)
        print(f"{name:30s} {dist:8.2f} km {violation:20d} {seconds:7.2f} s")
    best_name = min(results, key=lambda n: pb.cost(results[n][0]))
    best = results[best_name][0]
    dist, violation = pb.evaluate(best)
    print(f"borne inferieure (arbre couvrant minimum) : {bound:.2f} km -> la meilleure tournee est au plus "
          f"a {100 * (dist - bound) / bound:.0f} % de l'optimum")
    print(f"meilleure tournee ({best_name}) :")
    loads = pb.loads(best)
    steps = [f"{pb.ids[0]} (depart, {pb.start_load} velos)"]
    steps += [f"{pb.ids[s]} ({'+' if pb.qty[s] > 0 else ''}{pb.qty[s]} -> {l})" for s, l in zip(best, loads)]
    steps.append(f"{pb.ids[0]} (retour)")
    for k in range(0, len(steps), 6):
        print("   " + " | ".join(steps[k:k + 6]))
    return best_name, best


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--city", default="Casablanca", choices=list(DEPOTS))
    ap.add_argument("--all", action="store_true", help="les quatre villes")
    ap.add_argument("--horizon", type=float, default=2, help="nombre de jours de desequilibre a corriger")
    ap.add_argument("--capacity", type=int, default=30, help="capacite du camion (velos)")
    ap.add_argument("--start-load", type=int, default=10, help="velos dans le camion au depart")
    ap.add_argument("--trips", default=str(ROOT / "data" / "trips_history.jsonl"))
    ap.add_argument("--stations", default=str(ROOT / "data" / "stations.json"))
    args = ap.parse_args()

    stations = load_balances(args.trips, args.stations)
    for city in (DEPOTS if args.all else [args.city]):
        pb = Problem(stations, city, args.horizon, args.capacity, args.start_load)
        report(pb, city, solve(pb))


if __name__ == "__main__":
    main()
