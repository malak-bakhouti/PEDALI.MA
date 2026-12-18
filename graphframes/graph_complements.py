"""Partie 6 (complements) : notions du cours GraphFrames non utilisees dans graph_analysis.py.

Sous-graphes (filterVertices, filterEdges, dropIsolatedVertices), degrees, bfs, triangleCount, labelPropagation.
Entree : s3a://lake/gold/graph_export/{sommets,aretes} (ecrit par graph_analysis.py).

Usage (Jupyter / cluster) : python graphframes/graph_complements.py
"""
import os
import sys

from graphframes import GraphFrame
from pyspark import StorageLevel
from pyspark.sql import functions as F

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
sys.path.insert(0, os.path.join(WORK, "pipeline"))
from pedali_spark import get_spark

EXPORT = "s3a://lake/gold/graph_export"


def show_path(paths):
    cols = [F.col(c).id.alias(c) if c.startswith("v") or c in ("from", "to") else F.col(c).trajets.alias(c) for c in paths.columns]
    print("nombre de sauts :", (len(paths.columns) - 1) // 2)
    paths.select(cols).show(3, truncate=False)


def run(spark, export=EXPORT):
    v = spark.read.parquet(f"{export}/sommets").select("id", "name", "city", "zone_type", "capacity")
    e = spark.read.parquet(f"{export}/aretes").select("src", "dst", "trajets")
    g = GraphFrame(v, e)
    print("graphe complet :", g.vertices.count(), "sommets,", g.edges.count(), "aretes")

    print("\n== degrees : stations les plus connectees ==")
    g.degrees.join(v, "id").orderBy(F.desc("degree")).select("id", "city", "zone_type", "degree").show(5)

    print("== Sous-graphe : Casablanca, liaisons d'au moins 3 trajets, sans station isolee ==")
    casa = g.filterVertices("city = 'Casablanca'").filterEdges("trajets >= 3").dropIsolatedVertices()
    print("sous-graphe Casablanca :", casa.vertices.count(), "sommets,", casa.edges.count(), "aretes")

    print("\n== bfs : chemin le plus court de S-CAS-005 vers la gare S-CAS-066 ==")
    show_path(g.bfs("id = 'S-CAS-005'", "id = 'S-CAS-066'", maxPathLength=3))

    print("== bfs : boucle touristique S-MAR-003 -> S-MAR-009 en passant par des liaisons d'au moins 30 trajets ==")
    show_path(g.bfs("id = 'S-MAR-003'", "id = 'S-MAR-009'", edgeFilter="trajets >= 30", maxPathLength=3))

    print("== triangleCount : stations dans le plus de triangles (sens ignore) ==")
    tri = g.triangleCount(StorageLevel.MEMORY_AND_DISK)
    tri.select("id", "city", "zone_type", "count").orderBy(F.desc("count")).show(5)
    tri.filter(F.col("id").isin("S-MAR-003", "S-MAR-007", "S-MAR-009")).select("id", "count").show()

    print("== labelPropagation : communautes de stations ==")
    lp = g.labelPropagation(maxIter=5)
    lp.groupBy("city").agg(F.countDistinct("label").alias("communautes")).orderBy("city").show()


if __name__ == "__main__":
    spark = get_spark("pedali-graph-complements")
    spark.sparkContext.setLogLevel("ERROR")
    run(spark)
    spark.stop()
