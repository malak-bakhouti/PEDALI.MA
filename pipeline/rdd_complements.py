"""Partie 2 (complements) : notions du cours sur les RDD non utilisees dans rdd_analysis.py.

parallelize, flatMap, groupByKey, sortByKey, sortBy, mapPartitions, join / leftOuterJoin, countByValue, lookup,
reduce, take, foreach, persist, getNumPartitions, variable broadcastee, accumulateurs, saveAsTextFile.

Usage (Jupyter / cluster) : python pipeline/rdd_complements.py
Usage (local)             : python pipeline/rdd_complements.py --local data
"""
import argparse
import json
import os
import sys

from pyspark import StorageLevel

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
LAKE = "s3a://lake"


def parse(line, bad_lines):
    try:
        return [json.loads(line)]
    except ValueError:
        bad_lines.add(1)
        return []


def battery_stats(rows):
    total, n = 0, 0
    for e in rows:
        if e.get("battery_pct") is not None:
            total += e["battery_pct"]
            n += 1
    yield (total, n)


def run(spark, history, stations_path, out_dir):
    sc = spark.sparkContext

    bad_lines = sc.accumulator(0)
    duplicates = sc.accumulator(0)
    faults = sc.accumulator(0)

    lines = sc.textFile(history)
    print("partitions du fichier :", lines.getNumPartitions())

    events = lines.filter(lambda l: l.strip()).flatMap(lambda l: parse(l, bad_lines))
    events.persist(StorageLevel.MEMORY_AND_DISK)

    by_key = events.map(lambda e: ((e["trip_id"], e["status"]), e)).groupByKey()
    by_key.foreach(lambda kv: duplicates.add(len(kv[1]) - 1))
    unique = by_key.map(lambda kv: list(kv[1])[0]).persist(StorageLevel.MEMORY_AND_DISK)
    unique.foreach(lambda e: faults.add(1) if e["status"] == "FAULT_REPORTED" else None)

    print("evenements lus :", events.count())
    print("lignes JSON invalides (accumulateur) :", bad_lines.value)
    print("doublons (accumulateur) :", duplicates.value)
    print("pannes signalees (accumulateur) :", faults.value)

    statuses = unique.map(lambda e: e["status"]).countByValue()
    print("evenements par statut (countByValue) :", dict(sorted(statuses.items())))

    ended = unique.filter(lambda e: e["status"] == "ENDED").cache()

    total = ended.map(lambda e: e["price_mad"]).reduce(lambda a, b: a + b)
    print("chiffre d'affaires total (reduce) :", round(total, 2))

    revenue = ended.map(lambda e: (e["city"], e["price_mad"])).reduceByKey(lambda a, b: a + b)
    print("CA par ville trie par ville (sortByKey) :", [(c, round(v, 2)) for c, v in revenue.sortByKey().collect()])
    casa = ended.map(lambda e: (e["city"], e["price_mad"])).lookup("Casablanca")
    print("trajets et CA de Casablanca (lookup) :", len(casa), round(sum(casa), 2))

    words = ended.flatMap(lambda e: [e["city"], e["vehicle_type"]])
    print("mots (flatMap) :", words.take(6))

    battery = unique.mapPartitions(battery_stats).reduce(lambda a, b: (a[0] + b[0], a[1] + b[1]))
    print("batterie moyenne (mapPartitions) :", round(battery[0] / battery[1], 1))

    stations = spark.read.option("multiLine", True).json(stations_path).select("station_id", "zone_type", "capacity")
    zones = sc.broadcast({r.station_id: r.zone_type for r in stations.collect()})
    by_zone = ended.map(lambda e: (zones.value.get(e["start_station"], "inconnue"), 1)).reduceByKey(lambda a, b: a + b)
    print("trajets par type de zone (variable broadcastee) :", sorted(by_zone.collect(), key=lambda kv: -kv[1]))

    capacity = stations.rdd.map(lambda r: (r.station_id, r.capacity))
    departures = ended.map(lambda e: (e["start_station"], 1)).reduceByKey(lambda a, b: a + b)
    joined = departures.join(capacity).mapValues(lambda v: (v[0], v[1], round(v[0] / v[1], 1)))
    top = joined.sortBy(lambda kv: -kv[1][2]).take(5)
    print("top 5 departs / capacite (join + sortBy) :", top)

    no_departure = capacity.leftOuterJoin(departures).filter(lambda kv: kv[1][1] is None).keys().collect()
    print("stations sans aucun depart (leftOuterJoin) :", len(no_departure))

    vehicles = sc.parallelize([("BIKE", "velo"), ("EBIKE", "velo electrique"), ("SCOOTER", "trottinette")], 2)
    per_type = ended.map(lambda e: (e["vehicle_type"], 1)).reduceByKey(lambda a, b: a + b).join(vehicles)
    print("trajets par type de vehicule (parallelize + join) :", per_type.map(lambda kv: (kv[1][1], kv[1][0])).collect())

    jvm = sc._jvm
    path = jvm.org.apache.hadoop.fs.Path(out_dir)
    path.getFileSystem(sc._jsc.hadoopConfiguration()).delete(path, True)
    revenue.map(lambda kv: f"{kv[0]};{round(kv[1], 2)}").coalesce(1).saveAsTextFile(out_dir)
    print("CA par ville sauvegarde (saveAsTextFile) :", out_dir)

    events.unpersist()
    unique.unpersist()


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", help="dossier local contenant trips_history.jsonl et stations.json")
    args = ap.parse_args()

    if args.local:
        from pyspark.sql import SparkSession
        spark = SparkSession.builder.appName("pedali-02-rdd-complements").master("local[2]").getOrCreate()
        base = os.path.abspath(args.local)
        history, stations, out = f"file://{base}/trips_history.jsonl", f"{base}/stations.json", f"file://{base}/ca_par_ville_rdd"
    else:
        sys.path.append(os.path.join(WORK, "pipeline"))
        from pedali_spark import get_spark
        spark = get_spark("pedali-02-rdd-complements")
        history = f"{LAKE}/bronze/history/trips_history.jsonl"
        stations = f"{LAKE}/bronze/history/stations.json"
        out = f"{LAKE}/gold/ca_par_ville_rdd"
    spark.sparkContext.setLogLevel("ERROR")
    run(spark, history, stations, out)
    spark.stop()
