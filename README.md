# PEDALI.MA

Big Data platform for a shared mobility service.

## Academic context

| | |
|---|---|
| Type | Academic mini project |
| Module | Big Data |
| Professor | Prof. Samiya QANOUNE |
| School | EMSI Rabat - 5th year, Computer Science and Networks Engineering, Digital Development and Information Systems |
| Academic year | 2026 - 2027 |
| Authors | Malak Bakhouti ([@malak-bakhouti](https://github.com/malak-bakhouti)) and Mohamed EL-GHAZOUI ([@Med-EL-GHAZOUI](https://github.com/Med-EL-GHAZOUI)) |
| Report (in French) | [docs/Rapport_Mini_Projet_PEDALI.pdf](docs/Rapport_Mini_Projet_PEDALI.pdf) |

## Project description

Pedali.ma is a fictional bike, e-bike and scooter sharing service, deployed in four Moroccan cities
(Casablanca, Rabat, Marrakech, Tangier) with 400 stations. Each trip produces events (reservation,
unlock, end of trip, cancellation, breakdown) that arrive continuously and in large volume.

This project builds the full data pipeline, from ingestion to analysis:

- **Ingestion**: a Kafka producer replays or simulates the event stream (late events, duplicates and breakdowns included).
- **Distributed processing**: Apache Spark on a cluster (1 Master, 2 Workers) with RDDs, DataFrames, Spark SQL and UDFs.
- **Streaming**: Spark Structured Streaming reads the Kafka topic, with a watermark to handle late events.
- **Layered storage**: MinIO (S3) data lake organised in Bronze (raw), Silver (clean) and Gold (indicators)
  in Delta Lake format, with restart after a stop thanks to checkpoints.
- **Graph analysis**: the station network is modelled with GraphFrames and GraphX (degrees, net balance, PageRank,
  corridors) to find the stations that need rebalancing.

```
Producer  ->  Kafka  ->  Spark Structured Streaming  ->  MinIO : Bronze -> Silver -> Gold (Delta)
(events)    (topic trips)                                                       |
                                                              GraphFrames / GraphX (network analysis)
```

| Milestone | Content | Report (in French) |
|---|---|---|
| Milestone 1 | Parts 1 to 3: environment, RDDs, DataFrames / SQL / UDF, Parquet export | [docs/rapport_jalon1.pdf](docs/rapport_jalon1.pdf) |
| Milestone 2 | Parts 4 to 6: Kafka streaming, Bronze / Silver / Gold pipeline (Delta), graphs | [docs/rapport_jalon2.pdf](docs/rapport_jalon2.pdf) |

Technologies: Apache Spark 3.5, Kafka (KRaft), Delta Lake, MinIO, GraphFrames, GraphX (Scala), Docker Compose, Jupyter, Python 3.11.

Repository layout: `data/` (data generation and validation), `producer/` (Kafka producer), `pipeline/` (Spark jobs),
`graphframes/` and `graphx/` (graphs), `notebooks/` (Jupyter), `docker/` (cluster), `tests/`, `reports/` (execution evidence) and `docs/`.

## Key results

| Result | Value |
|---|---|
| Events processed | 50,000 (1,003 duplicates removed, 14,880 completed trips) |
| Same revenue calculation | RDD 985 ms, DataFrame 581 ms, Spark SQL 477 ms |
| Streaming vs batch reference | 2 completed trips of difference out of 14,880 (events more than 10 min late) |
| Stop and restart test | 16,000 events, no loss and no duplicate |
| Station graph | 400 stations, 11,484 edges |
| Hidden scenarios found | 4 / 4: emptying station S-CAS-005, tourist loop in Marrakech, commuter flows, faulty vehicle V-SC-0666 |

## Team organisation

The project is done by two people, with separate roles. `main` is the reference branch and holds the final version.
The branches `personne1`, `personne2`, `jalon1` and `jalon2` are snapshots (all at the same commit of 6 December 2026, an ancestor of `main`):
they are no longer updated and do not contain the latest fixes. Each member's work can be followed in the task lists
and in the commit prefixes (`Partie N (P1)` / `Partie N (P2)`).

| | Person 1 | Person 2 |
|---|---|---|
| Role | Data Engineering | Data Analytics |
| Scope | Infrastructure, Kafka, Spark, streaming, storage | Data, validation, GraphFrames, GraphX, visualisation |
| Task list (in French) | [docs/personne1/TACHES.md](docs/personne1/TACHES.md) | [docs/personne2/TACHES.md](docs/personne2/TACHES.md) |

## Git workflow

1. Commits prefixed by part and role: `Partie N (P1): ...` or `Partie N (P2): ...`.
2. Shared code is merged into `main` after review by the other member.
3. Schemas, column names and MinIO paths are defined together (see `docs/`).
4. Unit tests: `pip install -r requirements-dev.txt && pytest` (also run by GitHub Actions CI).

## Getting started

```bash
cd docker
cp .env.example .env     # then replace the CHANGER_MOI values (required); if ports 9000/9001 are taken: MINIO_API_PORT=9010, MINIO_CONSOLE_PORT=9011
docker compose -f docker-compose.yml -f docker-compose.storage.yml up -d --build
bash ../tests/check_storage.sh      # 7 checks (MinIO, lake bucket, Jupyter, Spark)
```

Interfaces: Spark Master http://localhost:8080 - Jupyter http://localhost:8888 - MinIO console as set in `.env`.

## Compatible versions

| Component | Version |
|---|---|
| Spark / PySpark | 3.5.3 (Scala 2.12) |
| Python (Master, Workers, Jupyter) | 3.11 |
| Kafka | 3.8.0 (KRaft mode) |
| Delta Lake | 3.2 |
| GraphFrames | 0.10.0 |
| hadoop-aws (S3A) | 3.3.4 |
| MinIO | Chainguard image |

## Documentation (in French)

- [Part 1 - Environment](docs/partie1_environnement.md)
- [Data schema](docs/schema_donnees.md)
- [Cluster: DAG, stages, RDDs](docs/partie_cluster_dag.md)
- Parts 4 to 6 (streaming, Delta Lake, graphs): see [the milestone 2 report](docs/rapport_jalon2.pdf), the docstrings in `pipeline/` and `graphframes/`, and the evidence in `reports/`
- [Mini project report (PDF)](docs/Rapport_Mini_Projet_PEDALI.pdf)
- [Demo scenario for the oral presentation](docs/soutenance_demo.md)

## Milestone 1 (Parts 1 to 3)

Data in the format of the assignment (see [schema](docs/schema_donnees.md)); report: [docs/rapport_jalon1.pdf](docs/rapport_jalon1.pdf).

```bash
python data/generate_stations.py && python producer/producer.py --mode file --n 50000
bash scripts/load_history.sh                       # history -> s3a://lake/bronze/history/
# notebooks to run in Jupyter (http://localhost:8888): 01, 02, 02b, 03, 03b
```

## Milestone 2 (Parts 4 to 6)

```bash
# Part 4: Kafka streaming (console, Bronze JSON, counts, watermark) - the producer sends in parallel
python producer/producer.py --mode kafka --bootstrap kafka:9092 --n 50000 --limit 9000 --rate 150     # in Jupyter
python pipeline/part4_streaming.py --seconds 100
python tests/check_watermark.py                    # event 15 min late
# Part 5: Bronze / Silver / Gold pipeline (Delta) and stop / restart test
python pipeline/medallion.py --seconds 300
python tests/check_pipeline_restart.py             # ~10 min: stop, 2 min of production, restart
# Part 6: graphs
python graphframes/graph_analysis.py               # GraphFrames + exports (s3a://lake/gold/graph_export, graph_analysis)
bash scripts/run_graphx.sh                         # GraphX (Scala) in spark-shell
python graphframes/plot_network.py Marrakech Casablanca
```

Report: [docs/rapport_jalon2.pdf](docs/rapport_jalon2.pdf).

## Extras: course concepts not covered by the milestones

Scripts added to apply the course concepts that were not used in parts 1 to 6.

| Script | Course chapter | Concepts |
|---|---|---|
| `pipeline/rdd_complements.py` | RDDs | accumulators, broadcast variable, `parallelize`, `flatMap`, `groupByKey`, `sortByKey`, `sortBy`, `mapPartitions`, `join`, `leftOuterJoin`, `countByValue`, `lookup`, `reduce`, `foreach`, `persist`, `getNumPartitions`, `saveAsTextFile` |
| `pipeline/df_complements.py` | Spark SQL | `Row`, DataFrame from an RDD of `Row`, `describe`, `drop`, `withColumnRenamed`, `where`, `distinct` |
| `graphframes/graph_complements.py` | GraphFrames | subgraphs (`filterVertices`, `filterEdges`, `dropIsolatedVertices`), `degrees`, `bfs`, `triangleCount`, `labelPropagation` |
| `graphx/GraphComplements.scala` | GraphX and Dataset | typed Dataset (`case class`), `triplets` view, `subgraph`, `reverse`, `joinVertices`, `collectNeighborIds`, `triangleCount`, `GraphLoader` |

```bash
python pipeline/rdd_complements.py                 # or locally: --local data
python pipeline/df_complements.py                  # or locally: --local data
python graphframes/graph_complements.py            # after graph_analysis.py
bash scripts/run_graphx_complements.sh             # GraphX (Scala) in spark-shell
```

The program output, comments and reports are in French.

## Dashboard

A Streamlit dashboard shows the main indicators: revenue and events per city, activity by hour and by day,
a map of the stations coloured by net balance, the stations to rebalance with the nearest stations that can send
vehicles, and the vehicles with the most breakdowns.

![Dashboard overview](screenshots/dashboard_overview.png)

![Rebalancing tab](screenshots/dashboard_rebalancing.png)

```bash
pip install -r dashboard/requirements.txt
python producer/producer.py --mode file --n 50000     # local data: data/trips_history.jsonl
streamlit run dashboard/app.py
```

In the sidebar, the `local` source reads the files in `data/`. The `minio` source reads the Silver layer and the graph
results from the data lake. It needs the Docker cluster to be running and the pipeline (`pipeline/medallion.py`,
`graphframes/graph_analysis.py`) to have been run; the MinIO user, password and port are read from `docker/.env`.

## Real-time rebalancing alerts

`pipeline/realtime_alerts.py` reads the Kafka stream with Structured Streaming and computes, for each station, the net
balance (arrivals - departures) over a 24-hour sliding window with a 1-hour step. A station is in **alert** when the
balance reaches 30 % of its capacity and in **urgency** at 50 % (the same thresholds as the batch analysis).
Alerts are written to a Delta table (`s3a://lake/gold/station_alerts`) with idempotent writes per micro-batch.

On the 50,000 events, S-CAS-005 (the emptying station) is in urgency in 698 windows, almost all the time; the next
station is in alert in 190 windows, which comes from normal daily variations.

```bash
python pipeline/realtime_alerts.py --seconds 600      # in Jupyter, with the Kafka producer
python pipeline/realtime_alerts.py --local data       # without Kafka: replays data/trips_history.jsonl as a file stream
```

## Demand forecasting (Spark MLlib)

`pipeline/demand_forecast.py` predicts the number of departures per station and per hour. Features: hour, day of the
week, weekend, city, zone type, capacity and the station's historical average at that hour. The model is trained on
the first 23 days and tested on the last 7 days, then used to forecast the next day (`s3a://lake/gold/demand_forecast`).

| Model | RMSE | MAE |
|---|---|---|
| Historical average (reference) | 0.2188 | 0.0889 |
| Linear regression | 0.2183 | 0.0892 |
| Random forest | 0.2176 | 0.0892 |

The random forest is the best model, but only slightly better than the historical average (81 % of its importance
comes from this feature). The generated data has no other pattern to learn: real data with weather and holidays would
make the model more useful. The forecast still finds the commuter flows: residential stations have 21.9 departures
expected at 8 am and 8.3 at 6 pm, business districts 4.0 and 17.4.

```bash
python pipeline/demand_forecast.py                    # in Jupyter, reads the Silver layer
python pipeline/demand_forecast.py --local data       # locally, from data/trips_history.jsonl
```

## Truck route optimisation

`routing/truck_route.py` plans the route of the rebalancing truck in each city. The truck leaves the main station
(depot), picks up the extra vehicles in the stations that fill up, drops them in the stations that empty, and comes back.
The quantity per station is its daily net balance times the horizon (2 days by default), and the load must stay
between 0 and the truck capacity (30 vehicles). The methods come from the course *Problèmes complexes et recherche
heuristique* (Prof. Michel SYSKA, Master MIAGE IA2): nearest neighbour (greedy), 2-opt descent, simulated annealing
and tabu search, with a minimum spanning tree (Prim) as a lower bound.

| City | Stops | Greedy | 2-opt | Simulated annealing | Tabu search | Lower bound (MST) |
|---|---|---|---|---|---|---|
| Casablanca | 44 | 84.42 km | 68.96 km | **60.84 km** | 62.71 km | 49.63 km |
| Marrakech | 37 | 54.12 km | **51.90 km** | **51.90 km** | **51.90 km** | 42.19 km |
| Rabat | 32 | 63.03 km | 51.96 km | **50.10 km** | **50.10 km** | 43.14 km |
| Tangier | 37 | 68.30 km | 59.57 km | **57.12 km** | 57.92 km | 47.13 km |

The best routes are 4 % (Marrakech) to 28 % (Casablanca) shorter than the greedy one and at most 23 % above the optimum. No route breaks the
truck capacity. In Casablanca, the truck first collects vehicles until it is full, then drops 23 of them at S-CAS-005.
Distances are straight-line distances between stations.

```bash
python routing/truck_route.py --all                   # needs data/trips_history.jsonl
python routing/truck_route.py --city Casablanca --horizon 3 --capacity 40
```

The route is also shown on a map in the dashboard (tab *Tournee du camion*).

![Truck route tab](screenshots/dashboard_truck_route.png)

## Results verified on the Docker cluster

All the scripts above were run end to end on the Docker cluster (Spark 1 master + 2 workers, Kafka, MinIO, Jupyter)
on an Apple Silicon laptop with 8 GB of RAM (Docker Desktop: 6 GB of memory, 40 GB disk limit).
`tests/check_storage.sh` returns 7 OK out of 7.

| Step | Result on the cluster |
|---|---|
| Bronze (`trips_raw`) | 50,000 events, exactly what the producer sent to Kafka |
| Silver (`trips_clean`) | 48,997 events: the 1,003 injected duplicates are removed |
| Gold `kpi_city_10min` (tumbling window, 10 min) | 12,476 rows |
| Gold `rates_city_sliding` (window 10 min, step 5 min) | 24,980 rows, about twice the tumbling table: each event falls in 2 windows |
| Gold `user_sessions` (session window, 5 min gap) | 31,445 rows |
| Graph analysis | 400 stations, 11,484 edges; Marrakech loop: 164 trips; S-CAS-005: 343 departures, 0 arrivals (-11.43 per day, 76 % of its capacity); 78 transfers proposed |
| Real-time alerts (Kafka, 51 micro-batches) | S-CAS-005 in urgency in 698 windows; 220 stations in alert, 44 in urgency |
| Restart of the alerts job | No micro-batch replayed, same summary: exactly-once confirmed (checkpoint + idempotent Delta writes) |
| Demand forecast | Random forest RMSE 0.2174 (reference 0.2188, linear regression 0.2183) |
| RDD and DataFrame extras | 1,003 duplicates and 658 breakdowns (accumulators); Casablanca: 5,268 trips, 75,430.27 MAD |
| GraphFrames and GraphX extras | Same results in Python and Scala: 2,735 triangles for S-CAS-005, 4 connected components (one per city) |
| Dashboard (`minio` source) | Reads the 48,997 events of the Silver layer |
| Data lake | 71.1 MiB in 4,617 objects (many small files written by the micro-batches) |

![Dashboard with the minio source](screenshots/dashboard_minio.png)

The *Reequilibrage* tab, read from MinIO: S-CAS-005 is the only station above the 30 % threshold.

![Rebalancing tab with the minio source](screenshots/dashboard_minio_rebalancing.png)

The `lake` bucket in the MinIO console after the run, with its four folders:

![MinIO lake bucket](screenshots/minio_lake_cluster.png)

The Gold tables are Delta tables. Each micro-batch is one transaction, written as one JSON file in `_delta_log`;
`_last_checkpoint` points to the last Parquet checkpoint of the log:

![Delta log of a Gold table](screenshots/minio_gold_delta_log.png)

The checkpoint of the alerts job keeps, for each micro-batch, the Kafka offsets already read (`offsets/0` to `offsets/50`).
This is why the second run of the job read nothing again:

![Kafka offsets in the checkpoint of the alerts job](screenshots/minio_checkpoint_offsets.png)

The Silver layer is written in Parquet, so Spark keeps its own commit log in `_spark_metadata`: one file per
micro-batch, merged into a `.compact` file every 10 batches. Spark only reads the Parquet files listed in this log,
which is how a failed batch never leaves half-written data:

![Spark metadata of the Silver layer](screenshots/minio_silver_spark_metadata.png)

Notes from the run:

- **Alerts: 220 stations on the cluster, 217 locally.** In `update` mode, each window is checked at every
  micro-batch with the events received so far. A window can cross the threshold and come back under it later.
  Kafka sends the data in 51 batches of 1,000 events, the local file stream in 20 bigger batches, so a few short-lived
  alerts differ. S-CAS-005 is in the same 698 windows in both cases.
- **GraphX `subgraph` keeps 100 stations, GraphFrames keeps 94.** Both keep the same 303 edges, but the GraphFrames
  script also calls `dropIsolatedVertices()`.
- **`labelPropagation` finds one community per city.** Inside a city, the generated destinations are random, so no
  neighbourhood stands out. Real trips would probably show communities.
- **Building the image on a laptop.** The Spark image needs about 8 GB of disk. Set a disk limit in Docker Desktop
  (Settings > Resources > Advanced) and keep enough free space on the computer. The Dockerfile retries the Maven
  downloads when the connection drops.

## Future work

| Idea | What it adds |
|---|---|
| Breakdown prediction | Classify vehicles at risk from their history (the faulty vehicle V-SC-0666 shows the data allows it) |
| Real road distances | Use the street network (OpenStreetMap) instead of straight-line distances for the truck route, and several trucks per city |
| More realistic data | Replay the project with the official producer and stations, real OpenStreetMap coordinates (some generated stations are in the sea), weather and public holidays |
| Scaling up | Test with millions of events on a larger cluster, deploy on Kubernetes or in the cloud, schedule batch jobs with Airflow |
| Data quality | Automatic checks before the Silver layer (negative price, zero duration, unknown station) with Great Expectations |

## Evidence (`reports/` folder)

| Deliverable | File |
|---|---|
| Milestone 1: explain(True), validation, RDD DAG | `jalon1_*.txt`, `rdd_dag_stages.txt` |
| Part 4: console sink, Bronze JSON, watermark | `streaming_part4_console.txt`, `streaming_part4_bronze_minio.txt`, `streaming_watermark_demo.txt` |
| Part 5: Bronze / Silver / Gold layers in MinIO | `pipeline_minio_layers.txt` |
| Part 5: DESCRIBE HISTORY of Gold, Silver and Gold samples | `pipeline_gold_evidence.txt` |
| Part 5: `kafka-consumer-groups.sh --describe` | `kafka_consumer_groups.txt` |
| Part 5: stop / restart with no loss and no duplicate | `pipeline_restart_output.txt`, `pipeline_full_run_progress.txt` |
| Part 6: GraphFrames, GraphX, comparison, exports | `graphframes_output.txt`, `graphx_output.txt`, `graph_comparison.txt`, `graph_analysis_minio.txt` |
| Part 6: network maps | `screenshots/jalon2_reseau_marrakech.png`, `screenshots/jalon2_reseau_casablanca.png` |
