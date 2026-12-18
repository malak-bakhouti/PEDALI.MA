"""Partie 3 (complements) : notions du cours Spark SQL non utilisees dans df_analysis.py.

Row, createDataFrame a partir d'un RDD de Row, describe, drop, withColumnRenamed, where, distinct.

Usage (Jupyter / cluster) : python pipeline/df_complements.py
Usage (local)             : python pipeline/df_complements.py --local data
"""
import argparse
import os
import sys

from pyspark.sql import Row
from pyspark.sql import functions as F

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
sys.path.insert(0, os.path.join(WORK, "data"))
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "data"))
from pedali_schema import read_trips

LAKE = "s3a://lake"


def run(spark, history):
    trips = read_trips(spark, history).dropDuplicates(["trip_id", "status"])
    ended = trips.where("status = 'ENDED'")

    print("== describe : statistiques des trajets termines ==")
    ended.describe("duration_s", "distance_km", "price_mad").show()

    print("== drop : colonnes inutiles pour l'analyse ==")
    light = ended.drop("user_id", "battery_pct", "end_station")
    print("colonnes avant :", len(ended.columns), "- apres :", len(light.columns))
    light.printSchema()

    print("== Row : libelles des types de vehicules ==")
    rows = spark.sparkContext.parallelize([
        Row(vehicle_type="BIKE", libelle="velo"),
        Row(vehicle_type="EBIKE", libelle="velo electrique"),
        Row(vehicle_type="SCOOTER", libelle="trottinette"),
    ])
    types = spark.createDataFrame(rows)
    types.show()

    (light.join(types, "vehicle_type")
     .groupBy("libelle")
     .agg(F.count("*").alias("trajets"), F.round(F.avg("price_mad"), 2).alias("prix_moyen"))
     .withColumnRenamed("libelle", "vehicule")
     .orderBy(F.desc("trajets"))
     .show())

    print("== distinct : villes et types de vehicules ==")
    light.select("city", "vehicle_type").distinct().orderBy("city", "vehicle_type").show(12)

    first = ended.orderBy("event_time").first()
    print("premier trajet termine (objet Row) :", first.trip_id, first.city, first["price_mad"])


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", help="dossier local contenant trips_history.jsonl")
    args = ap.parse_args()

    if args.local:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pedali-03-df-complements").master("local[2]").getOrCreate()
        history = f"file://{os.path.abspath(args.local)}/trips_history.jsonl"
    else:
        sys.path.insert(0, os.path.join(WORK, "pipeline"))
        from pedali_spark import get_spark
        spark = get_spark("pedali-03-df-complements")
        history = f"{LAKE}/bronze/history/trips_history.jsonl"
    spark.sparkContext.setLogLevel("ERROR")
    run(spark, history)
    spark.stop()
