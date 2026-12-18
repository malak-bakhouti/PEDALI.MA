"""Partie 4, au debit du sujet (producer.py --rate 20) : sinks console, latence mesuree et evenements en retard reels.

Topic, Bronze et checkpoints dedies (KAFKA_TOPIC, BRONZE_RAW, CHECKPOINT_ROOT) pour ne pas modifier les preuves
existantes. Lancer le producteur en parallele :
    python producer/producer.py --mode kafka --rate 20 --limit 3000 --topic trips_demo --bootstrap kafka:9092
"""
import os
import sys
import time
from datetime import timedelta

WORK = os.environ.get("PEDALI_WORK", "/home/jovyan/work")   # racine du projet dans le conteneur Jupyter
sys.path.insert(0, os.path.join(WORK, "data"))
sys.path.insert(0, os.path.join(WORK, "pipeline"))
import part4_streaming as p4
from pedali_spark import get_spark
from pyspark.sql import functions as F

SECONDS = int(sys.argv[1]) if len(sys.argv) > 1 else 200
spark = get_spark("pedali-part4-rate20", spark__sql__shuffle__partitions="3")
spark.sparkContext.setLogLevel("ERROR")
raw = p4.read_kafka(spark)
parsed = p4.parse_events(raw).filter("trip_id IS NOT NULL")

events, latencies, windows = [], [], {}


def keep_events(df, batch_id):
    rows = df.select("trip_id", "status", "city", "event_time", "kafka_ts", "partition", "offset").collect()
    now = time.time()
    latencies.extend(now - r.kafka_ts.timestamp() for r in rows)
    events.extend((batch_id, r) for r in rows)


def keep_windows(df, batch_id):
    for r in df.select(F.col("w.start").alias("s"), "city", "count").collect():
        windows[(r.s, r.city)] = r["count"]


agg = parsed.withWatermark("event_time", "10 minutes").groupBy(F.window("event_time", "10 minutes").alias("w"), "city").count()
queries = [
    p4.start_console_raw(parsed), p4.start_bronze_raw(raw), p4.start_counts(parsed),
    parsed.writeStream.foreachBatch(keep_events).trigger(processingTime=p4.TRIGGER).queryName("latence").start(),
    agg.writeStream.foreachBatch(keep_windows).outputMode("update").trigger(processingTime=p4.TRIGGER).queryName("wm").start(),
]
dropped_rows, watermarks, seen = 0, {}, set()
end = time.time() + SECONDS
while time.time() < end:
    time.sleep(2)
    p = queries[-1].lastProgress
    if p and p["batchId"] not in seen:
        seen.add(p["batchId"])
        dropped_rows += sum(s.get("numRowsDroppedByWatermark", 0) for s in p.get("stateOperators", []))
        watermarks[p["batchId"]] = p.get("eventTime", {}).get("watermark")
for q in queries:
    q.processAllAvailable()
for q in queries:
    q.stop()

true = {}
for _, r in events:
    t = r.event_time
    start = t - timedelta(minutes=t.minute % 10, seconds=t.second, microseconds=t.microsecond)
    true.setdefault((start, r.city), []).append(r)

print(f"\n== Debit : {len(events)} evenements lus au debit du sujet (20/s)")
lat = sorted(latencies)
print(f"== Latence Kafka -> traitement Spark : mediane {lat[len(lat) // 2]:.2f} s, p95 {lat[int(len(lat) * .95)]:.2f} s, max {lat[-1]:.2f} s")
lost = {k: len(v) - windows.get(k, 0) for k, v in true.items() if len(v) > windows.get(k, 0)}
print(f"== Watermark : {sum(lost.values())} evenements ecartes dans {len(lost)} fenetres (numRowsDroppedByWatermark = {dropped_rows})")
order = sorted((e for _, e in events), key=lambda r: r.kafka_ts)
shown = 0
for key in sorted(lost):
    for r in sorted(true[key], key=lambda r: r.kafka_ts, reverse=True)[:lost[key]]:
        before = max(e.event_time for e in order if e.kafka_ts < r.kafka_ts)
        delay = (before - r.event_time).total_seconds() / 60
        if delay > 10 and shown < 6:
            shown += 1
            print(f"   {r.trip_id} {r.status:14s} {r.city:11s} event_time={r.event_time:%Y-%m-%d %H:%M:%S} arrive apres {before:%H:%M:%S} "
                  f"(retard {delay:.1f} min) partition={r.partition} offset={r.offset} ; fenetre {key[0]:%H:%M} : "
                  f"{len(true[key])} recus, {windows.get(key, 0)} comptes")
spark.stop()
