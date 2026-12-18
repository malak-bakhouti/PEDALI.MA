"""Perspective 2 : prevision de la demande par station et par heure (Spark MLlib).

Silver (trajets termines) -> nombre de departs par station, jour et heure (grille complete, 0 si aucun depart)
  -> variables : heure, jour de la semaine, week-end, ville, type de zone, capacite,
                 moyenne historique de la station a cette heure (calculee sur la periode d'entrainement)
  -> entrainement sur les premiers jours, test sur les 7 derniers jours
  -> comparaison : moyenne historique (reference), regression lineaire, foret aleatoire
  -> prevision du lendemain par station et par heure -> GOLD s3a://lake/gold/demand_forecast (Parquet)

Usage (Jupyter / cluster) : python pipeline/demand_forecast.py
Usage (local)             : python pipeline/demand_forecast.py --local data
"""
import argparse
import os
import sys

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")
HERE = os.path.dirname(os.path.abspath(__file__))
for p in (os.path.join(WORK, "data"), os.path.join(WORK, "pipeline"), os.path.join(HERE, "..", "data"), HERE):
    sys.path.insert(0, p)
from pedali_schema import read_stations, read_trips
from pyspark.ml import Pipeline
from pyspark.ml.evaluation import RegressionEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.regression import LinearRegression, RandomForestRegressor
from pyspark.sql import functions as F

LAKE = "s3a://lake"
SILVER = f"{LAKE}/silver/trips_clean"
STATIONS = f"{LAKE}/bronze/history/stations.json"
OUTPUT = f"{LAKE}/gold/demand_forecast"
TEST_DAYS = 7


def hourly_departures(trips, stations):
    ended = (trips.filter("status = 'ENDED'")
             .withColumn("depart", F.to_timestamp(F.unix_timestamp("event_time") - F.col("duration_s")))
             .select(F.col("start_station").alias("station_id"), F.to_date("depart").alias("jour"),
                     F.hour("depart").alias("heure")))
    counts = ended.groupBy("station_id", "jour", "heure").agg(F.count("*").alias("departs"))
    days = ended.select("jour").distinct()
    hours = trips.sparkSession.range(24).select(F.col("id").cast("int").alias("heure"))
    grid = stations.select("station_id", "city", "zone_type", "capacity").crossJoin(days).crossJoin(hours)
    return grid.join(counts, ["station_id", "jour", "heure"], "left").fillna(0, ["departs"])


def add_calendar(df):
    return (df.withColumn("jour_semaine", F.dayofweek("jour"))
            .withColumn("week_end", F.when(F.col("jour_semaine").isin(1, 7), 1).otherwise(0)))


def add_history(df, train):
    history = train.groupBy("station_id", "heure").agg(F.avg("departs").alias("moyenne_station_heure"))
    return df.join(history, ["station_id", "heure"], "left").fillna(0, ["moyenne_station_heure"])


def build_pipeline(model):
    stages = [StringIndexer(inputCol=c, outputCol=f"{c}_idx", handleInvalid="keep") for c in ("city", "zone_type")]
    stages.append(OneHotEncoder(inputCols=["city_idx", "zone_type_idx", "heure", "jour_semaine"],
                                outputCols=["city_vec", "zone_vec", "heure_vec", "jour_vec"], handleInvalid="keep"))
    stages.append(VectorAssembler(inputCols=["city_vec", "zone_vec", "heure_vec", "jour_vec", "week_end",
                                             "capacity", "moyenne_station_heure"], outputCol="features"))
    stages.append(model)
    return Pipeline(stages=stages)


def run(spark, trips, stations, output):
    data = add_calendar(hourly_departures(trips, stations)).cache()
    last = data.agg(F.max("jour")).first()[0]
    split = F.date_sub(F.lit(last), TEST_DAYS - 1)
    train_raw, test_raw = data.filter(F.col("jour") < split), data.filter(F.col("jour") >= split)
    train, test = add_history(train_raw, train_raw).cache(), add_history(test_raw, train_raw).cache()
    print(f"lignes station x jour x heure : entrainement {train.count()}, test {test.count()} ({TEST_DAYS} derniers jours)")

    rmse = RegressionEvaluator(labelCol="departs", predictionCol="prediction", metricName="rmse")
    mae = RegressionEvaluator(labelCol="departs", predictionCol="prediction", metricName="mae")
    models = {
        "regression lineaire": LinearRegression(labelCol="departs", regParam=0.01),
        "foret aleatoire": RandomForestRegressor(labelCol="departs", numTrees=40, maxDepth=8, seed=42),
    }
    baseline = test.withColumn("prediction", F.col("moyenne_station_heure"))
    scores = {"moyenne historique (reference)": (rmse.evaluate(baseline), mae.evaluate(baseline))}
    fitted = {}
    for name, model in models.items():
        fitted[name] = build_pipeline(model).fit(train)
        pred = fitted[name].transform(test)
        scores[name] = (rmse.evaluate(pred), mae.evaluate(pred))

    print("\n== Erreur sur les 7 jours de test (departs par station et par heure) ==")
    for name, (r, m) in scores.items():
        print(f"{name:32s} RMSE = {r:.4f}   MAE = {m:.4f}")
    best = min(models, key=lambda n: scores[n][0])
    print("meilleur modele :", best)

    importances = fitted["foret aleatoire"].stages[-1].featureImportances
    print("importance de la moyenne historique (foret) :", round(float(importances[importances.size - 1]), 3))

    full = add_history(data, data)
    final = build_pipeline(models[best]).fit(full)
    tomorrow = F.date_add(F.lit(last), 1)
    future = add_calendar(stations.select("station_id", "city", "zone_type", "capacity")
                          .crossJoin(spark.range(24).select(F.col("id").cast("int").alias("heure")))
                          .withColumn("jour", tomorrow))
    future = add_history(future, full)
    forecast = (final.transform(future)
                .withColumn("departs_prevus", F.round(F.greatest(F.col("prediction"), F.lit(0.0)), 2))
                .select("jour", "heure", "station_id", "city", "zone_type", "capacity", "departs_prevus"))

    print(f"\n== Prevision du {forecast.first()['jour']} : 10 creneaux station x heure les plus demandes ==")
    forecast.orderBy(F.desc("departs_prevus")).show(10, truncate=False)
    print("== Departs prevus par heure, par type de zone (matin et soir) ==")
    (forecast.filter(F.col("heure").isin(8, 18)).groupBy("zone_type").pivot("heure", [8, 18])
     .agg(F.round(F.sum("departs_prevus"), 1)).orderBy("zone_type").show(truncate=False))

    forecast.write.mode("overwrite").partitionBy("city").parquet(output)
    print("prevision ecrite :", output)


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--local", help="dossier local avec trips_history.jsonl et stations.json")
    args = ap.parse_args()
    if args.local:
        from pyspark.sql import SparkSession
        spark = (SparkSession.builder.appName("pedali-demand-forecast").master("local[2]")
                 .config("spark.sql.shuffle.partitions", "8").config("spark.driver.memory", "2g").getOrCreate())
        base = os.path.abspath(args.local)
        trips = read_trips(spark, f"file://{base}/trips_history.jsonl").dropDuplicates(["trip_id", "status"])
        stations = read_stations(spark, f"{base}/stations.json")
        output = f"file://{base}/demand_forecast"
    else:
        from pedali_spark import get_spark
        spark = get_spark("pedali-demand-forecast")
        trips = spark.read.parquet(SILVER)
        stations = read_stations(spark, STATIONS)
        output = OUTPUT
    spark.sparkContext.setLogLevel("ERROR")
    run(spark, trips, stations.cache(), output)
    spark.stop()
