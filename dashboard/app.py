"""Tableau de bord PEDALI.MA (Streamlit).

Deux sources de donnees :
  - local : data/trips_history.jsonl et data/stations.json (apres python producer/producer.py --mode file --n 50000)
  - minio : couche Silver (s3a://lake/silver/trips_clean) et resultats des graphes (s3a://lake/gold/graph_analysis)
    identifiants et port lus dans docker/.env (MINIO_ROOT_USER, MINIO_ROOT_PASSWORD, MINIO_API_PORT)

Usage : streamlit run dashboard/app.py
"""
import json
import math
import os
from pathlib import Path

import sys

import pandas as pd
import pydeck as pdk
import streamlit as st

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "routing"))
import truck_route as tr
CITIES = ["Casablanca", "Marrakech", "Rabat", "Tanger"]

st.set_page_config(page_title="PEDALI.MA", layout="wide")


def docker_env():
    values = {}
    path = ROOT / "docker" / ".env"
    if path.exists():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                values[key.strip()] = value.strip().strip('"').strip("'")
    return values


def s3_config():
    env = docker_env()
    port = env.get("MINIO_API_PORT", "9000")
    return {
        "endpoint": os.environ.get("S3_ENDPOINT", f"http://localhost:{port}"),
        "key": os.environ.get("S3_ACCESS_KEY", env.get("MINIO_ROOT_USER", "")),
        "secret": os.environ.get("S3_SECRET_KEY", env.get("MINIO_ROOT_PASSWORD", "")),
    }


def s3_options():
    c = s3_config()
    return {"key": c["key"], "secret": c["secret"], "client_kwargs": {"endpoint_url": c["endpoint"]}}


def minio_help(error):
    c = s3_config()
    text = str(error)
    if not c["key"]:
        return ("Identifiants MinIO introuvables : creer docker/.env a partir de docker/.env.example "
                "(MINIO_ROOT_USER, MINIO_ROOT_PASSWORD).")
    if "connect" in text.lower() or "endpoint" in text.lower():
        return (f"MinIO ne repond pas sur {c['endpoint']}. Lancer d'abord le cluster :\n\n"
                "cd docker && docker compose -f docker-compose.yml -f docker-compose.storage.yml up -d\n\n"
                "Si le port MinIO n'est pas 9000, le definir dans docker/.env (MINIO_API_PORT).")
    if isinstance(error, FileNotFoundError) or "not found" in text.lower() or "nosuchkey" in text.lower() or "no such" in text.lower() or "does not exist" in text.lower():
        return ("La couche Silver n'existe pas encore dans MinIO. Executer d'abord le pipeline :\n\n"
                "python pipeline/medallion.py --seconds 300 (dans Jupyter, avec le producteur Kafka)")
    if "access denied" in text.lower() or "signature" in text.lower() or "invalidaccesskey" in text.lower():
        return "MinIO refuse les identifiants : verifier MINIO_ROOT_USER et MINIO_ROOT_PASSWORD dans docker/.env."
    return "Verifier que le cluster Docker tourne et que la couche Silver a ete creee par pipeline/medallion.py."


@st.cache_data
def load_stations():
    return pd.DataFrame(json.loads((ROOT / "data" / "stations.json").read_text(encoding="utf-8")))


@st.cache_data
def load_trips(source):
    if source == "minio":
        trips = pd.read_parquet("s3://lake/silver/trips_clean", storage_options=s3_options())
    else:
        trips = pd.read_json(ROOT / "data" / "trips_history.jsonl", lines=True)
        trips = trips.drop_duplicates(["trip_id", "status"])
    trips["event_time"] = pd.to_datetime(trips["event_time"], utc=True)
    trips["city"] = trips["city"].astype(str)
    return trips


@st.cache_data
def load_graph_results(result_type):
    try:
        df = pd.read_parquet("s3://lake/gold/graph_analysis", storage_options=s3_options(),
                             filters=[("result_type", "=", result_type)])
    except Exception:
        return None
    df["city"] = df["city"].astype(str)
    return df


def distance_km(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = 0.5 - math.cos((lat2 - lat1) * p) / 2 + math.cos(lat1 * p) * math.cos(lat2 * p) * (1 - math.cos((lon2 - lon1) * p)) / 2
    return 12742 * math.asin(math.sqrt(a))


def net_balance(ended, stations):
    days = max(1, ended["event_time"].dt.date.nunique())
    dep = ended.groupby("start_station").size().rename("departs")
    arr = ended.groupby("end_station").size().rename("arrivees")
    bal = stations.set_index("station_id").join(dep).join(arr).fillna({"departs": 0, "arrivees": 0})
    bal["solde_jour"] = ((bal["arrivees"] - bal["departs"]) / days).round(2)
    bal["ratio_capacite"] = (bal["solde_jour"].abs() / bal["capacity"]).round(3)
    return bal.reset_index(), days


def suggest_transfers(bal, threshold, nb_sources=3):
    rows = []
    for _, s in bal[(bal["solde_jour"] < 0) & (bal["ratio_capacite"] >= threshold)].iterrows():
        donors = bal[(bal["city"] == s["city"]) & (bal["solde_jour"] > 0)].copy()
        donors["distance_km"] = donors.apply(
            lambda d: distance_km(s["latitude"], s["longitude"], d["latitude"], d["longitude"]), axis=1)
        for _, d in donors.nsmallest(nb_sources, "distance_km").iterrows():
            rows.append({"station a remplir": s["station_id"], "ville": s["city"], "solde / jour": s["solde_jour"],
                         "ratio capacite": f"{s['ratio_capacite']:.0%}", "station source": d["station_id"],
                         "excedent source / jour": d["solde_jour"], "distance (km)": round(d["distance_km"], 2)})
    return pd.DataFrame(rows)


st.sidebar.title("PEDALI.MA")
source = st.sidebar.radio("Source des donnees", ["local", "minio"],
                          help="local : fichiers du dossier data/ ; minio : couche Silver du lac de donnees")
cities = st.sidebar.multiselect("Villes", CITIES, default=CITIES)

try:
    trips = load_trips(source)
except Exception as e:
    st.error(f"Impossible de lire les donnees ({source}) : {e}")
    if source == "minio":
        st.info(minio_help(e))
    else:
        st.info("Generer d'abord les donnees : python producer/producer.py --mode file --n 50000")
    st.stop()

stations = load_stations()
trips = trips[trips["city"].isin(cities)]
stations = stations[stations["city"].isin(cities)]
ended = trips[(trips["status"] == "ENDED") & trips["end_station"].notna()]

st.title("PEDALI.MA - Tableau de bord")
st.caption(f"Source : {source} - {len(trips):,} evenements sans doublon".replace(",", " "))

overview, activity, network, rebalancing, route_tab, faults = st.tabs(
    ["Vue d'ensemble", "Activite", "Carte des stations", "Reequilibrage", "Tournee du camion", "Pannes"])

with overview:
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Evenements", f"{len(trips):,}".replace(",", " "))
    c2.metric("Trajets termines", f"{len(ended):,}".replace(",", " "))
    c3.metric("Chiffre d'affaires", f"{ended['price_mad'].sum():,.0f} MAD".replace(",", " "))
    c4.metric("Duree moyenne", f"{ended['duration_s'].mean() / 60:.1f} min")

    left, right = st.columns(2)
    with left:
        st.subheader("Chiffre d'affaires par ville (MAD)")
        st.bar_chart(ended.groupby("city")["price_mad"].sum().round(2))
    with right:
        st.subheader("Evenements par statut")
        st.bar_chart(trips["status"].value_counts())

    st.subheader("Trajets termines par ville et type de vehicule")
    st.dataframe(ended.pivot_table(index="city", columns="vehicle_type", values="trip_id", aggfunc="count"),
                 width="stretch")

with activity:
    st.subheader("Trajets termines par heure de la journee")
    by_hour = ended.assign(heure=ended["event_time"].dt.hour).pivot_table(
        index="heure", columns="city", values="trip_id", aggfunc="count").fillna(0)
    st.line_chart(by_hour)

    st.subheader("Trajets termines par jour")
    by_day = ended.assign(jour=ended["event_time"].dt.date).pivot_table(
        index="jour", columns="city", values="trip_id", aggfunc="count").fillna(0)
    totals = by_day.sum(axis=1)
    if len(by_day) > 2 and totals.iloc[-1] < 0.5 * totals.median():
        by_day = by_day.iloc[:-1]
        st.caption("Le dernier jour, incomplet dans les donnees, n'est pas affiche.")
    st.line_chart(by_day)

    st.subheader("Top 10 des stations de depart")
    top = ended.groupby("start_station").size().nlargest(10).rename("trajets").reset_index()
    st.dataframe(top.merge(stations[["station_id", "name", "zone_type"]], left_on="start_station", right_on="station_id")
                 .drop(columns="station_id"), width="stretch", hide_index=True)

bal, days = net_balance(ended, stations)

with network:
    st.subheader("Solde net par station (arrivees - departs, par jour)")
    st.caption(f"Rouge : la station se vide. Vert : elle se remplit. Taille du point : |solde| par rapport a la capacite. "
               f"Moyenne sur {days} jours.")
    city_map = st.selectbox("Ville", cities, key="map_city") if cities else None
    pts = bal[bal["city"] == city_map].copy()
    pts["color"] = pts["solde_jour"].apply(lambda v: [200, 40, 40, 200] if v < 0 else [40, 150, 70, 200])
    pts["radius"] = 60 + pts["ratio_capacite"] * 900
    if len(pts):
        st.pydeck_chart(pdk.Deck(
            map_style=None,
            initial_view_state=pdk.ViewState(latitude=pts["latitude"].mean(), longitude=pts["longitude"].mean(), zoom=11.5),
            layers=[pdk.Layer("ScatterplotLayer", pts, get_position=["longitude", "latitude"],
                              get_fill_color="color", get_radius="radius", pickable=True)],
            tooltip={"text": "{station_id} - {name}\nZone : {zone_type}\nSolde : {solde_jour} / jour\nCapacite : {capacity}"}))
    st.dataframe(pts.sort_values("solde_jour")[["station_id", "name", "zone_type", "capacity", "departs", "arrivees",
                                                "solde_jour", "ratio_capacite"]],
                 width="stretch", hide_index=True)

with rebalancing:
    st.subheader("Stations a reequilibrer")
    threshold = st.slider("Seuil d'alerte : |solde journalier| / capacite", 0.05, 1.0, 0.30, 0.05)
    alerts = bal[bal["ratio_capacite"] >= threshold].sort_values("ratio_capacite", ascending=False)
    st.write(f"{len(alerts)} station(s) au-dessus du seuil de {threshold:.0%}.")
    st.dataframe(alerts[["station_id", "city", "zone_type", "capacity", "solde_jour", "ratio_capacite"]],
                 width="stretch", hide_index=True)

    st.subheader("Transferts proposes")
    st.caption("Pour chaque station qui se vide : les 3 stations les plus proches de la meme ville qui ont un excedent.")
    transfers = suggest_transfers(bal, threshold)
    if transfers.empty:
        st.info("Aucune station qui se vide au-dessus de ce seuil.")
    else:
        st.dataframe(transfers, width="stretch", hide_index=True)

    if source == "minio":
        rec = load_graph_results("recommandations")
        if rec is not None and len(rec):
            st.subheader("Recommandations calculees par graph_analysis.py (couche Gold)")
            details = pd.json_normalize(rec["detail"].apply(json.loads))
            st.dataframe(pd.concat([rec[["city", "entity", "value"]].reset_index(drop=True), details], axis=1),
                         width="stretch", hide_index=True)

@st.cache_data
def plan_route(balances, city, horizon, capacity, start_load):
    pb = tr.Problem(balances, city, horizon, capacity, start_load)
    greedy = tr.nearest_neighbour(pb)
    routes = {"plus proche voisin (glouton)": greedy, "descente 2-opt": tr.two_opt(pb, greedy),
              "recherche tabou": tr.tabu_search(pb, greedy),
              "recuit simule": tr.simulated_annealing(pb, greedy, seed=0)}
    rows = [{"methode": n, "distance (km)": round(pb.evaluate(r)[0], 2), "velos hors capacite": pb.evaluate(r)[1]}
            for n, r in routes.items()]
    best = min(routes.values(), key=pb.cost)
    stops = [{"ordre": 0, "station": pb.ids[0], "action": "depart du depot", "velos": 0, "charge": pb.start_load,
              "lat": pb.coords[0][0], "lon": pb.coords[0][1]}]
    for k, (st_idx, load) in enumerate(zip(best, pb.loads(best)), 1):
        q = int(pb.qty[st_idx])
        stops.append({"ordre": k, "station": pb.ids[st_idx], "action": "recuperer" if q > 0 else "deposer",
                      "velos": abs(q), "charge": load, "lat": pb.coords[st_idx][0], "lon": pb.coords[st_idx][1]})
    return pd.DataFrame(rows), pd.DataFrame(stops), round(tr.mst_lower_bound(pb), 2), pb.n


with route_tab:
    st.subheader("Tournee du camion de reequilibrage")
    st.caption("Le camion part de la gare principale, recupere les velos en trop et les depose dans les stations "
               "qui en manquent, sans depasser sa capacite. Methodes du cours de recherche heuristique.")
    c1, c2, c3 = st.columns(3)
    route_city = c1.selectbox("Ville", [c for c in CITIES if c in cities] or CITIES, key="route_city")
    horizon = c2.slider("Desequilibre a corriger (jours)", 1, 3, 2)
    capacity = c3.slider("Capacite du camion (velos)", 15, 50, 30, 5)
    balances = bal.set_index("station_id")[["city", "latitude", "longitude", "solde_jour"]]
    methods, stops, bound, n_stops = plan_route(balances, route_city, horizon, capacity, min(10, capacity))
    best_km = methods["distance (km)"].min()
    m1, m2, m3 = st.columns(3)
    m1.metric("Stations a visiter", n_stops)
    m2.metric("Meilleure tournee", f"{best_km} km")
    m3.metric("Borne inferieure (arbre couvrant)", f"{bound} km", help="Aucune tournee ne peut etre plus courte")
    st.dataframe(methods, width="stretch", hide_index=True)
    path = stops[["lon", "lat"]].values.tolist() + [stops[["lon", "lat"]].values.tolist()[0]]
    stops["color"] = stops["action"].map({"recuperer": [40, 150, 70, 220], "deposer": [200, 40, 40, 220]}).apply(
        lambda c: c if isinstance(c, list) else [30, 30, 30, 255])
    st.pydeck_chart(pdk.Deck(
        map_style=None,
        initial_view_state=pdk.ViewState(latitude=stops["lat"].mean(), longitude=stops["lon"].mean(), zoom=11),
        layers=[pdk.Layer("PathLayer", [{"path": path}], get_path="path", get_color=[60, 90, 200, 180],
                          width_min_pixels=3),
                pdk.Layer("ScatterplotLayer", stops, get_position=["lon", "lat"], get_fill_color="color",
                          get_radius=120, pickable=True)],
        tooltip={"text": "{ordre}. {station}\n{action} {velos} velo(s)\ncharge du camion : {charge}"}))
    st.caption("Vert : le camion recupere des velos. Rouge : il en depose. Noir : depot.")
    st.dataframe(stops.drop(columns=["lat", "lon", "color"]), width="stretch", hide_index=True)

with faults:
    st.subheader("Vehicules avec le plus de pannes signalees")
    fault = trips[trips["status"] == "FAULT_REPORTED"]
    top_faults = fault.groupby(["vehicle_id", "vehicle_type", "city"]).size().nlargest(10).rename("pannes").reset_index()
    st.dataframe(top_faults, width="stretch", hide_index=True)
    if len(top_faults) > 1:
        first, second = top_faults.iloc[0], top_faults.iloc[1]
        st.write(f"{first['vehicle_id']} cumule {first['pannes']} pannes, contre {second['pannes']} pour le suivant : "
                 f"vehicule a retirer pour maintenance.")
    st.subheader("Taux de panne par ville")
    rate = (trips.groupby("city")["status"].apply(lambda s: (s == "FAULT_REPORTED").mean() * 100)).round(2)
    st.bar_chart(rate.rename("taux de panne (%)"))
