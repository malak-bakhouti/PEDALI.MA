"""Partie 3 : execute la jointure + agregation puis garde la Spark UI ouverte (port 4040) pour les captures DAG / SQL."""
import os
import sys
import time

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")   # racine du projet dans le conteneur Jupyter
sys.path.insert(0, os.path.join(WORK, "data"))
sys.path.insert(0, os.path.join(WORK, "pipeline"))
from pedali_schema import read_stations
from pedali_spark import get_spark
from pyspark.sql import functions as F

spark = get_spark("pedali-part3-ui", spark__sql__adaptive__enabled="false")
trips = spark.read.parquet("s3a://lake/silver/trips_history").filter("status = 'ENDED'")
stations = read_stations(spark, "s3a://lake/bronze/history/stations.json")
spark.sparkContext.setJobDescription("Partie 3 : jointure trajets x stations + agregation")
joined = trips.join(stations.select(F.col("station_id").alias("start_station"), "zone_type"), "start_station")
joined.groupBy("city", "zone_type").agg(F.count("*").alias("trajets"), F.round(F.sum("price_mad"), 2).alias("ca")).collect()
print("UI PRETE", flush=True)
time.sleep(int(sys.argv[1]) if len(sys.argv) > 1 else 300)
