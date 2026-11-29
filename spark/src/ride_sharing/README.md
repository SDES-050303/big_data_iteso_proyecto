# Ride-sharing streaming pipeline — Final Project Part II

Big Data Engineering · ITESO · Sergio David Elizondo Silva

```
producer.py (kafka-python)  ──►  Kafka topic `ride-trips` (3 partitions)
                                        │
                     ┌──────────────────┴──────────────────┐
                     ▼                                     ▼
        spark_consumer.py                        flink_consumer.py
        Spark Structured Streaming               PyFlink Table API / Flink SQL
        watermark 2 min                          watermark 2 min
        foreachBatch → JDBC staging → upsert     JDBC sink with PRIMARY KEY (upsert)
                     └──────────────────┬──────────────────┘
                                        ▼
                PostgreSQL `ridesharing`: trips · city_window_metrics · zone_demand
                (engine column = 'spark' | 'flink')
```

| File | What it is |
| --- | --- |
| `producer.py` | Generates random ride-sharing trips (3 cities, 20 zones, 4 vehicle types) and sends them as JSON to Kafka, key = city |
| `spark_consumer.py` | Spark Structured Streaming consumer: parse, clean, enrich, tumbling + sliding event-time windows, upsert to PostgreSQL |
| `flink_consumer.py` | Flink consumer with the same logic using Flink SQL window TVFs (TUMBLE, HOP) and the JDBC upsert sink |
| `sql/schema.sql` | PostgreSQL tables, primary keys and constraints |
| `sql/validation_queries.sql` | Queries that read the persisted data (counts, GROUP BY, Spark vs Flink comparison) |
| `download_flink_jars.sh` | Downloads the Flink JDBC connector and the PostgreSQL driver |
| `.env.example` | Configuration template; credentials are read from environment variables only |

## Run it with the course Docker setup

All commands from the root of the repository.

### 1. Infrastructure (once)

```bash
# Spark notebook container (creates the spark-cluster_default network)
cd infra/spark-cluster && docker compose up -d && cd ../..
# Kafka
cd infra/kafka && docker compose up -d && cd ../..
# Flink (build the image the first time)
cd infra/flink && docker build -f base/Dockerfile -t pyflink:2.0.1 . && docker compose up -d && cd ../..
# PostgreSQL on the same network
docker run -d --name postgres-iteso --network spark-cluster_default \
  -e POSTGRES_PASSWORD='<your-password>' -p 5432:5432 postgres:16
```

### 2. Database and topic (once)

```bash
docker exec -i postgres-iteso psql -U postgres -c "CREATE DATABASE ridesharing;"
docker exec -i postgres-iteso psql -U postgres -d ridesharing < spark/src/ride_sharing/sql/schema.sql

docker compose -f infra/kafka/docker-compose.yml exec kafka \
  /opt/kafka/bin/kafka-topics.sh --create --bootstrap-server localhost:9092 \
  --topic ride-trips --partitions 3 --replication-factor 1
```

### 3. Credentials

```bash
cp spark/src/ride_sharing/.env.example spark/src/ride_sharing/.env   # edit PG_PASSWORD
```
`.env` is git-ignored. Inside each container load it with `set -a; source .env; set +a`.

### 4. Producer (terminal 1)

```bash
docker compose -f infra/spark-cluster/docker-compose.yml exec spark-notebook bash
pip install kafka-python
cd /opt/spark/work-dir/src/ride_sharing
python3 producer.py --broker kafka:9093 --topic ride-trips --rate 2
```

### 5. Spark consumer (terminal 2)

```bash
docker compose -f infra/spark-cluster/docker-compose.yml exec spark-notebook bash
cd /opt/spark/work-dir/src/ride_sharing
unset PYSPARK_DRIVER_PYTHON PYSPARK_DRIVER_PYTHON_OPTS   # the image sets them to jupyter
set -a; source .env; set +a
python3 spark_consumer.py --reset
```
Spark UI: http://localhost:4040 (close any running notebook kernel first, it holds port 4040).

### 6. Flink consumer (terminal 3)

```bash
docker exec -it flink-jobmanager bash
cd /opt/flink/work-dir/src/ride_sharing
bash download_flink_jars.sh              # first time only
set -a; source .env; set +a              # includes FLINK_JOBMANAGER=flink-jobmanager:8081
python flink_consumer.py
```
Flink Web UI: http://localhost:8081 (the job appears under *Running Jobs*). Stop it with Ctrl+C
or *Cancel Job* in the Web UI.

### 7. Check the database (terminal 4)

```bash
docker exec -i postgres-iteso psql -U postgres -d ridesharing < spark/src/ride_sharing/sql/validation_queries.sql
# or interactively
docker exec -it postgres-iteso psql -U postgres -d ridesharing
```

## Notes

* Both consumers read the whole topic independently (Spark keeps its offsets in the checkpoint,
  Flink in its consumer group), so they can run at the same time against the same producer.
* Spark writes windows in **update** mode: a window row appears after the first micro-batch and is
  updated until the watermark closes it. Flink window TVFs emit each window **once**, when the
  watermark (event time − 2 min) passes the end of the window, so Flink rows show up ~3 minutes
  later but are final. Closed windows are identical in both engines (`sql/validation_queries.sql`, Q3).
* `--reset` deletes the Spark checkpoints so it starts again from the earliest offset.
