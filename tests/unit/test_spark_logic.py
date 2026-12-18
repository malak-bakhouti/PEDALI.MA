"""Regles metier Spark : schema, UDF trip_band, dedoublonnage. Demarre une SparkSession locale."""
from datetime import datetime

import pytest

pytest.importorskip("pyspark")
from df_analysis import trip_band, trip_band_native  # noqa: E402
from pedali_schema import STATIONS_SCHEMA, TRIPS_SCHEMA, clean_trips  # noqa: E402


@pytest.mark.parametrize("duration,expected", [(None, None), (0, "court"), (599, "court"), (600, "moyen"),
                                               (1800, "moyen"), (1801, "long")])
def test_trip_band_boundaries(duration, expected):
    assert trip_band(duration) == expected


def test_schema_matches_documented_fields():
    assert [f.name for f in TRIPS_SCHEMA] == ["trip_id", "user_id", "vehicle_id", "vehicle_type", "start_station",
                                              "end_station", "city", "status", "duration_s", "distance_km",
                                              "battery_pct", "price_mad", "event_time"]
    assert len(STATIONS_SCHEMA) == 8


@pytest.fixture(scope="module")
def spark():
    from pyspark.sql import SparkSession
    try:
        session = (SparkSession.builder.master("local[1]").appName("pedali-tests")
                   .config("spark.ui.enabled", "false").config("spark.sql.shuffle.partitions", "1").getOrCreate())
    except Exception as exc:  # Java absent ou incompatible
        pytest.skip(f"SparkSession indisponible : {exc}")
    yield session
    session.stop()


@pytest.mark.spark
def test_native_band_matches_python_udf(spark):
    durations = [None, 0, 599, 600, 1800, 1801, 5000]
    df = spark.createDataFrame([(d,) for d in durations], "duration_s int")
    got = [r["band"] for r in df.select(trip_band_native("duration_s").alias("band")).collect()]
    assert got == [trip_band(d) for d in durations]


@pytest.mark.spark
def test_clean_trips_drops_redelivered_events(spark):
    rows = [("T1", "RESERVED"), ("T1", "ENDED"), ("T1", "ENDED"), ("T2", "ENDED")]
    df = spark.createDataFrame(rows, "trip_id string, status string")
    assert clean_trips(df).count() == 3
