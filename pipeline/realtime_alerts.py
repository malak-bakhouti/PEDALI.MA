"""Perspective 1 : alertes de reequilibrage en temps reel (Structured Streaming).

Kafka trips -> watermark 10 min + dropDuplicatesWithinWatermark -> trajets termines
            -> chaque trajet = -1 velo a la station de depart, +1 velo a la station d'arrivee
            -> fenetre glissante de 24 h (pas de 1 h) par station : solde net = arrivees - departs
            -> foreachBatch : |solde| / capacite >= 30 % -> alerte, >= 50 % -> urgence (memes seuils que le rapport)
            -> GOLD s3a://lake/gold/station_alerts (Delta, ecriture idempotente par batch_id) + console

Usage (Jupyter / cluster) : python pipeline/realtime_alerts.py --seconds 600
Usage (local, sans Kafka)  : python pipeline/realtime_alerts.py --local data
"""
import argparse
import os
import sys
import time

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
HERE = os.path.dirname(os.path.abspath(__file__))
for p in (os.path.join(WORK, "data"), os.path.join(WORK, "pipeline"), os.path.join(HERE, "..", "data"), HERE):
    sys.path.insert(0, p)
from pedali_schema import TRIPS_SCHEMA, read_stations
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

LAKE = "s3a://lake"
ALERTS = f"{LAKE}/gold/station_alerts"
CKPT = f"{LAKE}/checkpoints/p7_alerts"
STATIONS = f"{LAKE}/bronze/history/stations.json"


def station_flows(events: DataFrame) -> DataFrame:
    ended = (events.withWatermark("event_time", "10 minutes")
             .dropDuplicatesWithinWatermark(["trip_id", "status"])
             .filter("status = 'ENDED' AND end_station IS NOT NULL"))
    departures = ended.select(F.col("start_station").alias("station_id"), F.lit(-1).alias("delta"), "event_time")
    arrivals = ended.select(F.col("end_station").alias("station_id"), F.lit(1).alias("delta"), "event_time")
    return (departures.unionByName(arrivals)
            .groupBy(F.window("event_time", "24 hours", "1 hour").alias("w"), "station_id")
            .agg(F.sum("delta").alias("solde_24h"),
                 F.sum(F.when(F.col("delta") < 0, 1).otherwise(0)).alias("departs"),
                 F.sum(F.when(F.col("delta") > 0, 1).otherwise(0)).alias("arrivees"))
            .select(F.col("w.start").alias("debut_fenetre"), F.col("w.end").alias("fin_fenetre"),
                    "station_id", "solde_24h", "departs", "arrivees"))


def alerts_of_batch(batch: DataFrame, stations: DataFrame, alert: float, urgent: float) -> DataFrame:
    return (batch.join(F.broadcast(stations), "station_id")
            .withColumn("ratio_capacite", F.round(F.abs("solde_24h") / F.col("capacity"), 3))
            .withColumn("niveau", F.when(F.col("ratio_capacite") >= urgent, "urgence")
                        .when(F.col("ratio_capacite") >= alert, "alerte"))
            .withColumn("sens", F.when(F.col("solde_24h") < 0, "se vide").otherwise("se remplit"))
            .filter("niveau IS NOT NULL")
            .select("debut_fenetre", "fin_fenetre", "station_id", "city", "zone_type", "capacity",
                    "departs", "arrivees", "solde_24h", "ratio_capacite", "sens", "niveau"))


def make_writer(stations, args, sink):
    def write(batch, batch_id):
        alerts = alerts_of_batch(batch, stations, args.alert, args.urgent).cache()
        n = alerts.count()
        if n == 0:
            return
        alerts = alerts.withColumn("batch_id", F.lit(batch_id)).withColumn("detecte_a", F.current_timestamp())
        print(f"### batch {batch_id} : {n} station(s) en alerte", flush=True)
        alerts.orderBy(F.desc("ratio_capacite")).select("fin_fenetre", "station_id", "capacity", "departs", "arrivees",
                                                        "solde_24h", "sens", "niveau").show(5, truncate=False)
        if sink == "delta":
            (alerts.write.format("delta").mode("append")
             .option("txnAppId", "pedali_alerts").option("txnVersion", batch_id).save(ALERTS))
        else:
            alerts.write.mode("append").parquet(sink)
        alerts.unpersist()
    return write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--seconds", type=int, default=600)
    ap.add_argument("--alert", type=float, default=0.30, help="alerte : |solde 24 h| / capacite")
    ap.add_argument("--urgent", type=float, default=0.50, help="urgence : |solde 24 h| / capacite")
    ap.add_argument("--local", help="dossier local avec trips_history.jsonl et stations.json (sans Kafka)")
    args = ap.parse_args()

    if args.local:
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.appName("pedali-alerts-local").master("local[2]")
                 .config("spark.sql.shuffle.partitions", "4").getOrCreate())
        base = os.path.abspath(args.local)
        chunks = os.path.join(base, "stream_chunks")
        if not os.path.isdir(chunks):
            os.makedirs(chunks)
            lines = open(os.path.join(base, "trips_history.jsonl"), encoding="utf-8").read().splitlines()
            size = len(lines) // 20 + 1
            for i in range(0, len(lines), size):
                with open(os.path.join(chunks, f"part_{i // size:03d}.json"), "w", encoding="utf-8") as f:
                    f.write("\n".join(lines[i:i + size]) + "\n")
        events = spark.readStream.schema(TRIPS_SCHEMA).option("maxFilesPerTrigger", 1).json(chunks)
        stations = read_stations(spark, os.path.join(base, "stations.json"))
        sink, checkpoint = os.path.join(base, "station_alerts"), os.path.join(base, "checkpoints_alerts")
    else:
        sys.path.insert(0, os.path.join(WORK, "pipeline"))
        import part4_streaming as p4
        from pedali_spark import get_spark
        spark = get_spark("pedali-realtime-alerts", delta=True, spark__sql__shuffle__partitions="3")
        events = p4.parse_events(p4.read_kafka(spark)).filter("trip_id IS NOT NULL")
        stations = read_stations(spark, STATIONS)
        sink, checkpoint = "delta", CKPT
    spark.sparkContext.setLogLevel("ERROR")

    stations = stations.select("station_id", "city", "zone_type", "capacity").cache()
    query = (station_flows(events).writeStream.outputMode("update")
             .foreachBatch(make_writer(stations, args, sink))
             .option("checkpointLocation", checkpoint)
             .trigger(processingTime="5 seconds").queryName("station_alerts").start())

    end = time.time() + args.seconds
    while time.time() < end and query.isActive:
        time.sleep(5)
        if args.local and query.lastProgress and query.lastProgress["numInputRows"] == 0 and not query.status["isDataAvailable"]:
            break
    query.stop()

    result = spark.read.format("delta").load(ALERTS) if sink == "delta" else spark.read.parquet(sink)
    summary = (result.groupBy("station_id", "city", "sens")
               .agg(F.countDistinct("fin_fenetre").alias("fenetres_en_alerte"),
                    F.max("ratio_capacite").alias("ratio_max"),
                    F.max(F.when(F.col("niveau") == "urgence", 1).otherwise(0)).alias("urgence"))
               .orderBy(F.desc("fenetres_en_alerte")))
    print("\n== Stations en alerte sur les fenetres de 24 h ==")
    summary.show(15, truncate=False)
    print("stations en alerte :", summary.count(), "- dont en urgence :", summary.filter("urgence = 1").count())
    spark.stop()


if __name__ == "__main__":
    main()
