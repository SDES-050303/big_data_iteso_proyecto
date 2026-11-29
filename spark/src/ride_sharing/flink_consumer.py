"""
Ride-sharing consumer - Apache Flink (PyFlink Table API / Flink SQL)
====================================================================
Big Data Engineering | ITESO | Final Project - Part II

Kafka topic `ride-trips`  ->  Apache Flink  ->  PostgreSQL

Same three results as the Spark consumer, written to the same tables with
engine = 'flink':

  1. trips                : parsed, validated and enriched trips
  2. city_window_metrics  : 1-minute TUMBLE windows per city and vehicle type
  3. zone_demand          : 5-minute HOP windows (slide 1 min) per pickup zone

Event time comes from the `event_time_ms` field of the message, with a
watermark of 2 minutes (WATERMARK FOR event_ts AS event_ts - INTERVAL '2' MINUTE).
Window TVFs emit each window once, when the watermark passes its end.

The JDBC sink tables declare a PRIMARY KEY, so the Flink JDBC connector writes
in UPSERT mode (PostgreSQL dialect: INSERT ... ON CONFLICT ... DO UPDATE).

Credentials are read from environment variables (never hard-coded):
    PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, FLINK_JARS_DIR, CHECKPOINT_DIR

Run (inside the flink-jobmanager container):
    export PG_PASSWORD='...'
    export FLINK_JOBMANAGER=flink-jobmanager:8081   # optional: job shows in the Web UI
    python3 flink_consumer.py
"""

import glob
import os

from pyflink.common import Configuration
from pyflink.table import EnvironmentSettings, TableEnvironment

ENGINE = "flink"

# ─────────────────────────────────────────────
# Configuration (environment variables)
# ─────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9093")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ride-trips")
GROUP_ID = os.getenv("KAFKA_GROUP_ID", "flink-ride-sharing")
STARTUP_MODE = os.getenv("KAFKA_STARTUP_MODE", "earliest-offset")   # or latest-offset
FLINK_JARS_DIR = os.getenv("FLINK_JARS_DIR", "/opt/flink/work-dir/src/ride_sharing/jars")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/flink/work-dir/checkpoints/ride_sharing")
# host:port of the JobManager REST API, e.g. flink-jobmanager:8081.
# Empty = run in a local mini-cluster inside this Python process.
FLINK_JOBMANAGER = os.getenv("FLINK_JOBMANAGER", "")

PG_HOST = os.getenv("PG_HOST", "postgres-iteso")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "ridesharing")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD")          # required, no default on purpose
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"


def jdbc_options(table: str) -> str:
    """WITH (...) options shared by the three JDBC sinks."""
    return f"""
        'connector'                  = 'jdbc',
        'url'                        = '{JDBC_URL}',
        'table-name'                 = '{table}',
        'username'                   = '{PG_USER}',
        'password'                   = '{PG_PASSWORD}',
        'sink.buffer-flush.interval' = '2 s',
        'sink.buffer-flush.max-rows' = '500',
        'sink.max-retries'           = '3'
    """


def create_env() -> TableEnvironment:
    settings = EnvironmentSettings.new_instance().in_streaming_mode()
    if FLINK_JOBMANAGER:
        # Submit the job to the Flink session cluster (visible in the Flink Web UI)
        host, port = FLINK_JOBMANAGER.split(":")
        cfg = Configuration()
        cfg.set_string("execution.target", "remote")
        cfg.set_string("rest.address", host)
        cfg.set_string("rest.port", port)
        settings = settings.with_configuration(cfg)
    t_env = TableEnvironment.create(settings.build())
    conf = t_env.get_config()

    # JDBC connector + PostgreSQL driver (and Kafka connector when not in /opt/flink/lib)
    jars = sorted(glob.glob(os.path.join(FLINK_JARS_DIR, "*.jar")))
    if jars:
        conf.set("pipeline.jars", ";".join(f"file://{j}" for j in jars))
    conf.set("parallelism.default", "1")
    conf.set("table.local-time-zone", "UTC")                 # windows and timestamps in UTC
    conf.set("execution.checkpointing.interval", "10 s")     # commits Kafka offsets + flushes sinks
    conf.set("execution.checkpointing.dir", f"file://{CHECKPOINT_DIR}")
    conf.set("table.exec.source.idle-timeout", "30 s")      # an idle partition must not stall the watermark
    return t_env


def create_source(t_env: TableEnvironment):
    """Kafka source table with event time + watermark, and a cleaned view on top."""
    t_env.execute_sql(f"""
        CREATE TABLE trips_src (
            trip_id          STRING,
            event_time_ms    BIGINT,
            city             STRING,
            pickup_zone      STRING,
            dropoff_zone     STRING,
            pickup_lat       DOUBLE,
            pickup_lon       DOUBLE,
            dropoff_lat      DOUBLE,
            dropoff_lon      DOUBLE,
            driver_id        STRING,
            passenger_id     STRING,
            vehicle_type     STRING,
            distance_km      DOUBLE,
            duration_min     DOUBLE,
            surge_multiplier DOUBLE,
            fare_mxn         DOUBLE,
            payment_method   STRING,
            status           STRING,
            driver_rating    INT,
            kafka_partition  INT    METADATA FROM 'partition' VIRTUAL,
            kafka_offset     BIGINT METADATA FROM 'offset'    VIRTUAL,
            event_ts AS TO_TIMESTAMP_LTZ(event_time_ms, 3),
            WATERMARK FOR event_ts AS event_ts - INTERVAL '2' MINUTE
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{KAFKA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP}',
            'properties.group.id'          = '{GROUP_ID}',
            'scan.startup.mode'            = '{STARTUP_MODE}',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true',
            'json.fail-on-missing-field'   = 'false'
        )
    """)

    # Cleaning + derived columns. A view keeps event_ts as the rowtime attribute,
    # so the window TVFs below can use it.
    t_env.execute_sql("""
        CREATE TEMPORARY VIEW trips_clean AS
        SELECT
            *,
            CASE WHEN distance_km > 0 THEN ROUND(fare_mxn / distance_km, 2) END AS fare_per_km,
            surge_multiplier > 1.0 AS is_surge
        FROM trips_src
        WHERE trip_id IS NOT NULL
          AND event_time_ms IS NOT NULL
          AND city IS NOT NULL
          AND distance_km >= 0 AND fare_mxn >= 0 AND surge_multiplier >= 1
    """)


def create_sinks(t_env: TableEnvironment):
    """JDBC sink tables. PRIMARY KEY ... NOT ENFORCED => upsert mode."""
    t_env.execute_sql(f"""
        CREATE TABLE trips_sink (
            engine STRING, trip_id STRING, event_time TIMESTAMP(3),
            city STRING, pickup_zone STRING, dropoff_zone STRING,
            pickup_lat DOUBLE, pickup_lon DOUBLE, dropoff_lat DOUBLE, dropoff_lon DOUBLE,
            driver_id STRING, passenger_id STRING, vehicle_type STRING,
            distance_km DOUBLE, duration_min DOUBLE, surge_multiplier DOUBLE,
            fare_mxn DOUBLE, fare_per_km DOUBLE, is_surge BOOLEAN,
            payment_method STRING, status STRING, driver_rating INT,
            kafka_partition INT, kafka_offset BIGINT,
            PRIMARY KEY (engine, trip_id) NOT ENFORCED
        ) WITH ({jdbc_options('trips')})
    """)

    t_env.execute_sql(f"""
        CREATE TABLE city_window_metrics_sink (
            engine STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3),
            city STRING, vehicle_type STRING,
            trips BIGINT, completed_trips BIGINT, cancelled_trips BIGINT,
            revenue_mxn DOUBLE, avg_fare_mxn DOUBLE, avg_distance_km DOUBLE,
            avg_duration_min DOUBLE, avg_surge DOUBLE, max_surge DOUBLE, avg_rating DOUBLE,
            PRIMARY KEY (engine, window_start, city, vehicle_type) NOT ENFORCED
        ) WITH ({jdbc_options('city_window_metrics')})
    """)

    t_env.execute_sql(f"""
        CREATE TABLE zone_demand_sink (
            engine STRING, window_start TIMESTAMP(3), window_end TIMESTAMP(3),
            city STRING, pickup_zone STRING,
            requests BIGINT, cancelled BIGINT, avg_surge DOUBLE, demand_level STRING,
            PRIMARY KEY (engine, window_start, city, pickup_zone) NOT ENFORCED
        ) WITH ({jdbc_options('zone_demand')})
    """)


def build_statement_set(t_env: TableEnvironment):
    """The three continuous INSERT queries, submitted together as ONE Flink job."""
    stmt_set = t_env.create_statement_set()

    # 1) Enriched trips
    stmt_set.add_insert_sql(f"""
        INSERT INTO trips_sink
        SELECT
            '{ENGINE}', trip_id, CAST(event_ts AS TIMESTAMP(3)),
            city, pickup_zone, dropoff_zone,
            pickup_lat, pickup_lon, dropoff_lat, dropoff_lon,
            driver_id, passenger_id, vehicle_type,
            distance_km, duration_min, surge_multiplier,
            fare_mxn, fare_per_km, is_surge,
            payment_method, status, driver_rating,
            kafka_partition, kafka_offset
        FROM trips_clean
    """)

    # 2) 1-minute TUMBLE windows per city and vehicle type
    stmt_set.add_insert_sql(f"""
        INSERT INTO city_window_metrics_sink
        SELECT
            '{ENGINE}', window_start, window_end, city, vehicle_type,
            COUNT(*)                                                         AS trips,
            SUM(CASE WHEN status = 'completed' THEN 1 ELSE 0 END)            AS completed_trips,
            SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END)            AS cancelled_trips,
            ROUND(SUM(CASE WHEN status = 'completed' THEN fare_mxn ELSE 0 END), 2) AS revenue_mxn,
            ROUND(AVG(CASE WHEN status = 'completed' THEN fare_mxn END), 2)  AS avg_fare_mxn,
            ROUND(AVG(distance_km), 2)                                       AS avg_distance_km,
            ROUND(AVG(duration_min), 2)                                      AS avg_duration_min,
            ROUND(AVG(surge_multiplier), 3)                                  AS avg_surge,
            MAX(surge_multiplier)                                            AS max_surge,
            ROUND(AVG(CAST(driver_rating AS DOUBLE)), 2)                     AS avg_rating
        FROM TABLE(
            TUMBLE(TABLE trips_clean, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE)
        )
        GROUP BY window_start, window_end, city, vehicle_type
    """)

    # 3) 5-minute HOP windows sliding every minute, demand per pickup zone
    stmt_set.add_insert_sql(f"""
        INSERT INTO zone_demand_sink
        SELECT
            '{ENGINE}', window_start, window_end, city, pickup_zone,
            requests, cancelled, avg_surge,
            CASE WHEN requests >= 25 THEN 'high'
                 WHEN requests >= 10 THEN 'medium'
                 ELSE 'low' END AS demand_level
        FROM (
            SELECT
                window_start, window_end, city, pickup_zone,
                COUNT(*)                                              AS requests,
                SUM(CASE WHEN status = 'cancelled' THEN 1 ELSE 0 END) AS cancelled,
                ROUND(AVG(surge_multiplier), 3)                       AS avg_surge
            FROM TABLE(
                HOP(TABLE trips_clean, DESCRIPTOR(event_ts), INTERVAL '1' MINUTE, INTERVAL '5' MINUTE)
            )
            GROUP BY window_start, window_end, city, pickup_zone
        )
    """)
    return stmt_set


def main():
    if not PG_PASSWORD:
        raise SystemExit("PG_PASSWORD is not set. Run: export PG_PASSWORD='<password>'")

    t_env = create_env()
    create_source(t_env)
    create_sinks(t_env)

    result = build_statement_set(t_env).execute()
    job_client = result.get_job_client()
    print(f"Flink job submitted: {job_client.get_job_id()}")
    print(f"Reading {KAFKA_TOPIC} from {KAFKA_BOOTSTRAP}, writing to {JDBC_URL}  (Ctrl+C to stop)")

    try:
        result.wait()                      # blocks while the streaming job runs
    except KeyboardInterrupt:
        job_client.cancel().result()
        print("Job cancelled.")


if __name__ == "__main__":
    main()
