"""Partie 6 : analyse du reseau de stations avec GraphFrames (PySpark), a partir de la couche Silver.

  1. preparation : sommets = stations (id, ville, type de zone, capacite, coordonnees) ; aretes TRIP (station de depart ->
     station d'arrivee) agregees par couple de stations avec nombre de trajets, duree moyenne et distance moyenne, et une
     variante par periode (matin 6-10 h, journee 10-17 h, soir 17-6 h). Aretes orphelines exclues, boucles (depart = arrivee) a part.
  2. GraphFrame(vertices, edges) : nombres de sommets / aretes par ville, absence d'aretes orphelines
  3. motifs find() : allers-retours, boucles a 3 stations, corridors ; degres ponderes ; solde net par station et par periode
  4. export Parquet des memes tables (s3a://lake/gold/graph_export/) pour GraphX
  5. recommandation de reequilibrage (seuils explicites, couples station source -> station cible)
  6. resultats ecrits dans s3a://lake/gold/graph_analysis/ partitionne par city et result_type

Usage (Jupyter / cluster) : python graphframes/graph_analysis.py [--min-trips 3]
"""
import os
import argparse
import json
import math
import sys
import time

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")   # racine du projet dans le conteneur Jupyter
sys.path.insert(0, os.path.join(WORK, "data"))
sys.path.insert(0, os.path.join(WORK, "pipeline"))
from graphframes import GraphFrame
from pedali_schema import read_stations
from pedali_spark import get_spark
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

LAKE = "s3a://lake"
SILVER = f"{LAKE}/silver/trips_clean"
STATIONS = f"{LAKE}/bronze/history/stations.json"
EXPORT = f"{LAKE}/gold/graph_export"
ANALYSIS = f"{LAKE}/gold/graph_analysis"
PERIODS = ["matin", "journee", "soir"]


def period_of(hour):
    return (F.when((hour >= 6) & (hour < 10), "matin").when((hour >= 10) & (hour < 17), "journee").otherwise("soir"))


def prepare(spark: SparkSession):
    """Sommets, aretes agregees par couple, aretes par periode, boucles. Les aretes orphelines sont comptees puis exclues."""
    stations = read_stations(spark, STATIONS)
    vertices = stations.select(F.col("station_id").alias("id"), "name", "city", "district", "zone_type", "capacity", "latitude", "longitude")
    ended = (spark.read.parquet(SILVER).filter("status = 'ENDED' AND end_station IS NOT NULL")
             .withColumn("start_ts", F.to_timestamp(F.unix_timestamp("event_time") - F.col("duration_s")))
             .withColumn("period", period_of(F.hour("start_ts")))
             .select(F.col("start_station").alias("src"), F.col("end_station").alias("dst"), "period", "duration_s", "distance_km", "city"))

    ids = vertices.select(F.col("id").alias("sid"))
    orphans = ended.join(ids, ended.src == ids.sid, "left_anti").count() + ended.join(ids, ended.dst == ids.sid, "left_anti").count()
    known = (ended.join(ids.withColumnRenamed("sid", "s1"), ended.src == F.col("s1"), "left_semi")
             .join(ids.withColumnRenamed("sid", "s2"), F.col("dst") == F.col("s2"), "left_semi"))
    loops = known.filter("src = dst")
    trips = known.filter("src <> dst").cache()

    agg = [F.count("*").alias("trajets"), F.round(F.avg("duration_s"), 1).alias("duree_moy_s"), F.round(F.avg("distance_km"), 2).alias("distance_moy_km")]
    edges = trips.groupBy("src", "dst").agg(*agg)
    edges_period = trips.groupBy("src", "dst", "period").agg(*agg)
    return stations, vertices, edges, edges_period, loops, trips, orphans


def round_trips(g: GraphFrame) -> DataFrame:
    m = g.find("(a)-[e1]->(b); (b)-[e2]->(a)").filter("a.id < b.id")
    return m.select(F.col("a.id").alias("station_a"), F.col("b.id").alias("station_b"), F.col("a.city").alias("city"),
                    F.col("e1.trajets").alias("a_vers_b"), F.col("e2.trajets").alias("b_vers_a"),
                    (F.col("e1.trajets") + F.col("e2.trajets")).alias("total"))


def triangles(g: GraphFrame) -> DataFrame:
    m = g.find("(a)-[e1]->(b); (b)-[e2]->(c); (c)-[e3]->(a)").filter("a.id < b.id AND a.id < c.id AND b.id <> c.id")
    return m.select(F.col("a.id").alias("a"), F.col("b.id").alias("b"), F.col("c.id").alias("c"), F.col("a.city").alias("city"),
                    F.col("e1.trajets").alias("a_b"), F.col("e2.trajets").alias("b_c"), F.col("e3.trajets").alias("c_a"),
                    (F.col("e1.trajets") + F.col("e2.trajets") + F.col("e3.trajets")).alias("total"))


def degrees(g: GraphFrame) -> DataFrame:
    """Degres (voisins distincts) et degres ponderes par le nombre de trajets."""
    out_w = g.edges.groupBy(F.col("src").alias("id")).agg(F.sum("trajets").alias("departs"))
    in_w = g.edges.groupBy(F.col("dst").alias("id")).agg(F.sum("trajets").alias("arrivees"))
    return (g.vertices.select("id", "name", "city", "zone_type", "capacity")
            .join(g.outDegrees.withColumnRenamed("outDegree", "voisins_sortants"), "id", "left")
            .join(g.inDegrees.withColumnRenamed("inDegree", "voisins_entrants"), "id", "left")
            .join(out_w, "id", "left").join(in_w, "id", "left").na.fill(0))


def net_balance(edges_period: DataFrame, vertices: DataFrame, days: int, by_period: bool) -> DataFrame:
    """Solde net = arrivees - departs (par jour en moyenne). Negatif : la station se vide ; positif : elle sature."""
    dep = edges_period.select(F.col("src").alias("id"), "period", (-F.col("trajets")).alias("delta"))
    arr = edges_period.select(F.col("dst").alias("id"), "period", F.col("trajets").alias("delta"))
    keys = ["id", "period"] if by_period else ["id"]
    bal = dep.unionByName(arr).groupBy(*keys).agg((F.sum("delta") / days).alias("solde_jour"))
    return (bal.join(vertices.select("id", "name", "city", "zone_type", "capacity"), "id")
            .withColumn("ratio_capacite", F.round(F.abs("solde_jour") / F.col("capacity"), 3))
            .withColumn("solde_jour", F.round("solde_jour", 2)))


def haversine(lat1, lon1, lat2, lon2):
    p = math.pi / 180
    a = 0.5 - math.cos((lat2 - lat1) * p) / 2 + math.cos(lat1 * p) * math.cos(lat2 * p) * (1 - math.cos((lon2 - lon1) * p)) / 2
    return 12742 * math.asin(math.sqrt(a))


def recommend(bal, bal_p, pr, edges, vertices, alert: float, urgent: float, peak: float, corridor: int):
    """Transferts proposes aux camions : source (station qui a des vehicules en trop) -> cible (station qui en manque).

    Quatre criteres explicites :
      1. solde net journalier / capacite : alerte >= alert, urgence >= urgent ;
      2. solde net d'une periode (matin, journee, soir) / capacite >= peak : desequilibre de pointe ;
      3. PageRank : une station parmi les 10 premieres de sa ville est marquee prioritaire ;
      4. corridor : nombre de trajets du corridor le plus frequente touchant la station (signale si >= corridor).
    La quantite deplacee est repartie sur les stations donneuses les plus proches de la meme ville.
    """
    import pandas as pd
    day = bal.toPandas().assign(moment="jour")
    per = bal_p.toPandas().rename(columns={"period": "moment"})
    rank = pr.toPandas()
    rank["rang_pr"] = rank.groupby("city")["rank"].rank(ascending=False, method="first").astype(int)
    rang = dict(zip(rank.id, rank.rang_pr))
    corr = {}
    for e in edges.select("src", "dst", "trajets").collect():
        for sid in (e.src, e.dst):
            corr[sid] = max(corr.get(sid, 0), e.trajets)
    coords = {r.id: (r.latitude, r.longitude) for r in vertices.collect()}

    def niveau(r):
        if r.moment == "jour":
            return "urgence" if r.ratio_capacite >= urgent else "alerte" if r.ratio_capacite >= alert else None
        return "pointe" if r.ratio_capacite >= peak else None

    rows = []
    for moment, pdf in [("jour", day), ("matin", per[per.moment == "matin"]), ("journee", per[per.moment == "journee"]), ("soir", per[per.moment == "soir"])]:
        flagged = pdf.assign(niveau=pdf.apply(niveau, axis=1)).dropna(subset=["niveau"]).sort_values("ratio_capacite", ascending=False)
        for _, s in flagged.iterrows():
            vide = s.solde_jour < 0                                   # la station se vide : on lui apporte des vehicules
            others = pdf[(pdf.city == s.city) & (pdf.id != s.id) & ((pdf.solde_jour > 0) if vide else (pdf.solde_jour < 0))].copy()
            others["distance_km"] = [haversine(*coords[s.id], *coords[i]) for i in others.id]
            reste = abs(float(s.solde_jour))
            for _, o in others.sort_values(["distance_km", "id"]).iterrows():
                q = min(reste, abs(float(o.solde_jour)))
                if q < 0.1:
                    continue
                source, cible = (o.id, s.id) if vide else (s.id, o.id)
                rows.append({"source": source, "cible": cible, "station": s.id, "action": "reapprovisionner" if vide else "delester",
                             "city": s.city, "moment": moment, "niveau": s.niveau, "vehicules_jour": round(q, 2),
                             "solde_station_jour": float(s.solde_jour), "ratio_capacite": float(s.ratio_capacite),
                             "distance_km": round(float(o.distance_km), 2), "rang_pagerank_ville": int(rang.get(s.id, 0)),
                             "prioritaire": bool(rang.get(s.id, 999) <= 10), "trajets_corridor_max": int(corr.get(s.id, 0)),
                             "corridor_frequent": bool(corr.get(s.id, 0) >= corridor)})
                reste -= q
                if reste < 0.1:
                    break
    return pd.DataFrame(rows)


def long_format(spark, parts: dict) -> DataFrame:
    """Schema commun : result_type, city, entity, value, detail (JSON)."""
    dfs = []
    for result_type, (df, entity, value, detail_cols) in parts.items():
        dfs.append(df.select(F.lit(result_type).alias("result_type"), "city", entity.alias("entity"), F.col(value).cast("double").alias("value"),
                             (F.to_json(F.struct(*[F.col(c) for c in detail_cols])) if detail_cols else F.lit("{}")).alias("detail")))
    out = dfs[0]
    for d in dfs[1:]:
        out = out.unionByName(d)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--min-trips", type=int, default=3, help="seuil de trajets par arete pour les motifs")
    ap.add_argument("--days", type=int, default=30)
    ap.add_argument("--alert", type=float, default=0.30, help="alerte : |solde net journalier| / capacite")
    ap.add_argument("--urgent", type=float, default=0.50, help="urgence : |solde net journalier| / capacite")
    ap.add_argument("--peak", type=float, default=0.10, help="pointe : |solde d'une periode, par jour| / capacite")
    ap.add_argument("--corridor", type=int, default=30, help="corridor tres frequente : nombre de trajets sur la periode")
    args = ap.parse_args()

    spark = get_spark("pedali-graphframes")
    spark.sparkContext.setLogLevel("ERROR")
    t0 = time.time()
    stations, vertices, edges, edges_period, loops, trips, orphans = prepare(spark)
    vertices.cache(); edges.cache(); edges_period.cache()

    g = GraphFrame(vertices, edges)
    print(f"Graphe : {g.vertices.count()} sommets, {g.edges.count()} aretes (couples de stations), {edges_period.count()} aretes par periode")
    print(f"Boucles (depart = arrivee) mises a part : {loops.count()} trajets ; aretes orphelines : {orphans}")
    print("\n== Sommets et aretes par ville ==")
    per_city = (g.vertices.groupBy("city").agg(F.count("*").alias("sommets"))
                .join(g.edges.join(g.vertices.select(F.col("id").alias("src"), "city"), "src").groupBy("city")
                      .agg(F.count("*").alias("aretes"), F.sum("trajets").alias("trajets")), "city").orderBy("city"))
    per_city.show()
    assert g.edges.join(g.vertices.select(F.col("id").alias("src")), "src", "left_anti").count() == 0, "aretes orphelines (source)"
    assert g.edges.join(g.vertices.select(F.col("id").alias("dst")), "dst", "left_anti").count() == 0, "aretes orphelines (destination)"
    print("verification : aucune arete orpheline")
    print(f"preparation + comptages : {time.time() - t0:.1f} s")

    # ---- export Parquet pour GraphX (memes tables)
    vertices.write.mode("overwrite").parquet(f"{EXPORT}/sommets")
    edges.write.mode("overwrite").parquet(f"{EXPORT}/aretes")
    edges_period.write.mode("overwrite").parquet(f"{EXPORT}/aretes_periode")
    print(f"export Parquet : {EXPORT}/(sommets|aretes|aretes_periode)")

    # ---- motifs (aretes >= seuil)
    t1 = time.time()
    gm = GraphFrame(vertices, edges.filter(F.col("trajets") >= args.min_trips))
    cor = (edges.filter(F.col("trajets") >= args.min_trips).join(vertices.select(F.col("id").alias("src"), "city"), "src")
           .withColumn("corridor", F.concat_ws("->", "src", "dst")).orderBy(F.desc("trajets")))
    print(f"\n== Corridors les plus frequentes (>= {args.min_trips} trajets) ==")
    cor.select("corridor", "city", "trajets", "duree_moy_s", "distance_moy_km").show(10, truncate=False)
    rt = round_trips(gm).orderBy(F.desc("total")).cache()
    print(f"== Allers-retours A->B et B->A (aretes >= {args.min_trips}) : {rt.count()} paires ==")
    rt.show(10, truncate=False)
    tri = triangles(gm).orderBy(F.desc("total")).cache()
    print(f"== Boucles a trois stations A->B->C->A (aretes >= {args.min_trips}) : {tri.count()} boucles ==")
    tri.show(10, truncate=False)
    print(f"motifs : {time.time() - t1:.1f} s")

    # ---- degres, PageRank GraphFrames
    deg = degrees(g).cache()
    print("== Degres : 10 stations avec le plus de departs ==")
    deg.orderBy(F.desc("departs")).show(10, truncate=False)
    t2 = time.time()
    pr = g.pageRank(resetProbability=0.15, maxIter=10).vertices.select("id", "city", F.col("pagerank").alias("rank"))
    pr.cache().count()
    print(f"PageRank GraphFrames (non pondere, 10 iterations) : {time.time() - t2:.1f} s")
    pr.orderBy(F.desc("rank")).show(5)

    # ---- soldes nets
    bal = net_balance(edges_period, vertices, args.days, by_period=False).cache()
    bal_p = net_balance(edges_period, vertices, args.days, by_period=True).cache()
    print("== Soldes nets journaliers : stations qui se vident / saturent (rapport a la capacite) ==")
    bal.orderBy("solde_jour").show(8, truncate=False)
    bal.orderBy(F.desc("solde_jour")).show(5, truncate=False)
    print("== Solde net journalier par type de zone et par periode (flux pendulaires) ==")
    zone = (edges_period.join(vertices.select(F.col("id").alias("src"), F.col("zone_type").alias("zs")), "src")
            .join(vertices.select(F.col("id").alias("dst"), F.col("zone_type").alias("zd")), "dst"))
    dep_z = zone.groupBy(F.col("zs").alias("zone_type"), "period").agg((-F.sum("trajets") / args.days).alias("d"))
    arr_z = zone.groupBy(F.col("zd").alias("zone_type"), "period").agg((F.sum("trajets") / args.days).alias("a"))
    zb = (dep_z.join(arr_z, ["zone_type", "period"]).withColumn("solde_jour", F.round(F.col("d") + F.col("a"), 1))
          .select("zone_type", "period", "solde_jour"))
    piv = zb.groupBy("zone_type").pivot("period", PERIODS).agg(F.first("solde_jour")).orderBy("zone_type")
    piv.show(truncate=False)

    # ---- recommandation
    rec = recommend(bal, bal_p, pr, edges, vertices, args.alert, args.urgent, args.peak, args.corridor)
    rec_sdf = spark.createDataFrame(rec) if len(rec) else None
    print(f"== Transferts proposes (alerte >= {args.alert:.0%}, urgence >= {args.urgent:.0%} par jour ; pointe >= {args.peak:.0%} par periode) : {len(rec)} ==")
    print(rec[["moment", "niveau", "action", "source", "cible", "vehicules_jour", "ratio_capacite", "distance_km", "rang_pagerank_ville",
               "trajets_corridor_max"]].to_string(index=False) if len(rec) else "aucun")

    # ---- ecriture dans gold/graph_analysis (city x result_type)
    parts = {
        "degres": (deg, deg.id, "departs", ["voisins_sortants", "voisins_entrants", "departs", "arrivees", "zone_type"]),
        "pagerank_graphframes": (pr, pr.id, "rank", []),
        "soldes_nets": (bal, bal.id, "solde_jour", ["ratio_capacite", "capacity", "zone_type"]),
        "soldes_nets_periode": (bal_p, F.concat_ws("|", bal_p.id, bal_p.period), "solde_jour", ["period", "ratio_capacite", "capacity"]),
        "corridors": (cor.limit(200), F.col("corridor"), "trajets", ["duree_moy_s", "distance_moy_km"]),
        "allers_retours": (rt, F.concat_ws("<->", rt.station_a, rt.station_b), "total", ["a_vers_b", "b_vers_a"]),
        "boucles_3": (tri, F.concat_ws("->", tri.a, tri.b, tri.c, tri.a), "total", ["a_b", "b_c", "c_a"]),
    }
    if rec_sdf is not None:
        parts["recommandations"] = (rec_sdf, F.concat_ws("->", rec_sdf.source, rec_sdf.cible), "vehicules_jour",
                                    ["station", "action", "moment", "niveau", "ratio_capacite", "solde_station_jour", "distance_km", "rang_pagerank_ville",
                                     "prioritaire", "trajets_corridor_max", "corridor_frequent"])
    out = long_format(spark, parts)
    out.write.mode("overwrite").partitionBy("city", "result_type").parquet(ANALYSIS)
    print(f"\nResultats ecrits dans {ANALYSIS} (partitionne par city et result_type) : {spark.read.parquet(ANALYSIS).count()} lignes")
    print(f"duree totale : {time.time() - t0:.1f} s")
    spark.stop()


if __name__ == "__main__":
    main()
