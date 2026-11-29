"""
Ride-sharing consumer - Apache Spark Structured Streaming
=========================================================
Big Data Engineering | ITESO | Final Project - Part II

Kafka topic `ride-trips`  ->  Spark Structured Streaming  ->  PostgreSQL

Three streaming queries run at the same time over the same Kafka source:

  1. trips                : parsed, validated and enriched trips (deduplicated
                            by trip_id within the watermark)
  2. city_window_metrics  : 1-minute TUMBLING windows per city and vehicle type
  3. zone_demand          : 5-minute SLIDING windows (slide 1 min) per pickup zone

All windows use EVENT TIME (`event_time` field of the message) with a
2-minute watermark, so late events (the producer sends ~5 % of them) are still
counted when they arrive less than 2 minutes late, and windows older than the
watermark are finalized.

Each micro-batch is written with the JDBC data source inside `foreachBatch`
into a staging table, and then merged into the real table with
INSERT ... ON CONFLICT ... DO UPDATE (upsert), so re-processed rows update
instead of duplicating.

Credentials are read from environment variables (never hard-coded):
    PG_HOST, PG_PORT, PG_DB, PG_USER, PG_PASSWORD
    KAFKA_BOOTSTRAP, KAFKA_TOPIC, CHECKPOINT_DIR

Run (inside the spark-notebook container):
    export PG_PASSWORD='...'
    python3 spark_consumer.py --reset
"""

import argparse
import os
import shutil
from pathlib import Path

try:                       # inside the spark-notebook container (same as the course notebooks)
    import findspark
    findspark.init()
except ImportError:        # pyspark installed with pip
    pass

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (DoubleType, IntegerType, LongType, StringType,
                               StructField, StructType)

ENGINE = "spark"

# ─────────────────────────────────────────────
# Configuration (environment variables)
# ─────────────────────────────────────────────
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka:9093")
KAFKA_TOPIC = os.getenv("KAFKA_TOPIC", "ride-trips")
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "/opt/spark/work-dir/checkpoints/ride_sharing")
SPARK_PACKAGES = os.getenv(
    "SPARK_PACKAGES",
    "org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3,org.postgresql:postgresql:42.7.13",
)

PG_HOST = os.getenv("PG_HOST", "postgres-iteso")
PG_PORT = os.getenv("PG_PORT", "5432")
PG_DB = os.getenv("PG_DB", "ridesharing")
PG_USER = os.getenv("PG_USER", "postgres")
PG_PASSWORD = os.getenv("PG_PASSWORD")          # required, no default on purpose
JDBC_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"

WATERMARK = "2 minutes"
TRIGGER = "10 seconds"

# Schema of the JSON messages written by producer.py
TRIP_SCHEMA = StructType([
    StructField("trip_id", StringType()),
    StructField("event_time", StringType()),
    StructField("event_time_ms", LongType()),
    StructField("city", StringType()),
    StructField("pickup_zone", StringType()),
    StructField("dropoff_zone", StringType()),
    StructField("pickup_lat", DoubleType()),
    StructField("pickup_lon", DoubleType()),
    StructField("dropoff_lat", DoubleType()),
    StructField("dropoff_lon", DoubleType()),
    StructField("driver_id", StringType()),
    StructField("passenger_id", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("distance_km", DoubleType()),
    StructField("duration_min", DoubleType()),
    StructField("surge_multiplier", DoubleType()),
    StructField("fare_mxn", DoubleType()),
    StructField("payment_method", StringType()),
    StructField("status", StringType()),
    StructField("driver_rating", IntegerType()),
])


# ─────────────────────────────────────────────
# Spark session
# ─────────────────────────────────────────────
def create_spark() -> SparkSession:
    spark = (
        SparkSession.builder
        .appName("ride-sharing-spark-consumer")
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.session.timeZone", "UTC")      # store/aggregate in UTC
        # The JDBC driver converts timestamps with the JVM time zone -> force UTC
        .config("spark.driver.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.executor.extraJavaOptions", "-Duser.timezone=UTC")
        .config("spark.sql.shuffle.partitions", "4")      # small data per micro-batch
        .config("spark.ui.showConsoleProgress", "false")  # clean console for the demo
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark


# ─────────────────────────────────────────────
# Source + transformations (all lazy)
# ─────────────────────────────────────────────
def read_kafka(spark: SparkSession) -> DataFrame:
    """Kafka source: one row per message (key, value as bytes + metadata)."""
    return (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", KAFKA_TOPIC)
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "false")
        .load()
    )


def parse_trips(kafka_df: DataFrame) -> DataFrame:
    """Bytes -> JSON -> typed columns, keeping Kafka partition/offset for lineage."""
    return (
        kafka_df
        .select(
            F.from_json(F.col("value").cast("string"), TRIP_SCHEMA).alias("t"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
        )
        .select("t.*", "kafka_partition", "kafka_offset")
    )


def clean_and_enrich(trips: DataFrame) -> DataFrame:
    """Drop malformed events, derive event-time and business columns."""
    return (
        trips
        # Malformed / incomplete messages (from_json returns nulls) are dropped
        .filter(F.col("trip_id").isNotNull() & F.col("event_time_ms").isNotNull() & F.col("city").isNotNull())
        .filter((F.col("distance_km") >= 0) & (F.col("fare_mxn") >= 0) & (F.col("surge_multiplier") >= 1))
        .withColumn("event_time", F.timestamp_millis("event_time_ms"))
        .drop("event_time_ms")
        .withColumn("fare_per_km",
                    F.when(F.col("distance_km") > 0, F.round(F.col("fare_mxn") / F.col("distance_km"), 2)))
        .withColumn("is_surge", F.col("surge_multiplier") > 1.0)
        .withColumn("engine", F.lit(ENGINE))
    )


def build_trips_stream(enriched: DataFrame) -> DataFrame:
    """Query 1: one row per trip, deduplicated by trip_id inside the watermark."""
    return (
        enriched
        .withWatermark("event_time", WATERMARK)
        .dropDuplicatesWithinWatermark(["trip_id"])
        .select(
            "engine", "trip_id", "event_time", "city", "pickup_zone", "dropoff_zone",
            "pickup_lat", "pickup_lon", "dropoff_lat", "dropoff_lon", "driver_id",
            "passenger_id", "vehicle_type", "distance_km", "duration_min",
            "surge_multiplier", "fare_mxn", "fare_per_km", "is_surge",
            "payment_method", "status", "driver_rating", "kafka_partition", "kafka_offset",
        )
    )


def build_city_window_metrics(enriched: DataFrame) -> DataFrame:
    """Query 2: 1-minute tumbling windows per city and vehicle type."""
    completed = F.col("status") == "completed"
    return (
        enriched
        .withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", "1 minute"), "city", "vehicle_type")
        .agg(
            F.count("*").alias("trips"),
            F.sum(completed.cast("long")).alias("completed_trips"),
            F.sum((~completed).cast("long")).alias("cancelled_trips"),
            F.round(F.sum(F.when(completed, F.col("fare_mxn")).otherwise(0.0)), 2).alias("revenue_mxn"),
            F.round(F.avg(F.when(completed, F.col("fare_mxn"))), 2).alias("avg_fare_mxn"),
            F.round(F.avg("distance_km"), 2).alias("avg_distance_km"),
            F.round(F.avg("duration_min"), 2).alias("avg_duration_min"),
            F.round(F.avg("surge_multiplier"), 3).alias("avg_surge"),
            F.max("surge_multiplier").alias("max_surge"),
            F.round(F.avg("driver_rating"), 2).alias("avg_rating"),
        )
        .select(
            F.lit(ENGINE).alias("engine"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "vehicle_type", "trips", "completed_trips", "cancelled_trips",
            "revenue_mxn", "avg_fare_mxn", "avg_distance_km", "avg_duration_min",
            "avg_surge", "max_surge", "avg_rating",
        )
    )


def build_zone_demand(enriched: DataFrame) -> DataFrame:
    """Query 3: 5-minute sliding windows (every minute) of demand per pickup zone."""
    return (
        enriched
        .withWatermark("event_time", WATERMARK)
        .groupBy(F.window("event_time", "5 minutes", "1 minute"), "city", "pickup_zone")
        .agg(
            F.count("*").alias("requests"),
            F.sum((F.col("status") == "cancelled").cast("long")).alias("cancelled"),
            F.round(F.avg("surge_multiplier"), 3).alias("avg_surge"),
        )
        .withColumn(
            "demand_level",
            F.when(F.col("requests") >= 25, "high").when(F.col("requests") >= 10, "medium").otherwise("low"),
        )
        .select(
            F.lit(ENGINE).alias("engine"),
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "city", "pickup_zone", "requests", "cancelled", "avg_surge", "demand_level",
        )
    )


# ─────────────────────────────────────────────
# Sink: JDBC + upsert inside foreachBatch
# ─────────────────────────────────────────────
def jdbc_execute(spark: SparkSession, sql: str) -> int:
    """Run one SQL statement on PostgreSQL through the JDBC driver already loaded by Spark."""
    jvm = spark._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PG_USER)
    props.setProperty("password", PG_PASSWORD)
    conn = jvm.org.postgresql.Driver().connect(JDBC_URL, props)
    try:
        stmt = conn.createStatement()
        n = stmt.executeUpdate(sql)
        stmt.close()
        return n
    finally:
        conn.close()


def make_upsert(table: str, key_cols: list):
    """
    Return a foreachBatch function that:
      1. writes the micro-batch to <table>_stage_spark with the JDBC data source
      2. merges staging -> table with INSERT ... ON CONFLICT (keys) DO UPDATE
    """
    staging = f"{table}_stage_spark"

    def upsert(batch_df: DataFrame, batch_id: int):
        if batch_df.isEmpty():
            return
        rows = batch_df.count()
        cols = batch_df.columns

        (batch_df.write
            .format("jdbc")
            .option("url", JDBC_URL)
            .option("dbtable", staging)
            .option("user", PG_USER)
            .option("password", PG_PASSWORD)
            .option("driver", "org.postgresql.Driver")
            .option("truncate", "true")          # keep the staging table, empty it
            .mode("overwrite")
            .save())

        col_list = ", ".join(cols)
        updates = [f"{c} = EXCLUDED.{c}" for c in cols if c not in key_cols]
        if table != "trips":
            updates.append("updated_at = (now() AT TIME ZONE 'UTC')")
        merge_sql = (
            f"INSERT INTO {table} ({col_list}) "
            f"SELECT {col_list} FROM {staging} "
            f"ON CONFLICT ({', '.join(key_cols)}) DO UPDATE SET {', '.join(updates)}"
        )
        merged = jdbc_execute(batch_df.sparkSession, merge_sql)
        print(f"[{table}] batch {batch_id}: {rows} rows -> upserted {merged}")

    return upsert


# ─────────────────────────────────────────────
# Main
# ─────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Spark Structured Streaming consumer for ride-sharing trips.")
    parser.add_argument("--reset", action="store_true", help="Delete checkpoints and start from the earliest offset.")
    parser.add_argument("--timeout", type=int, default=0, help="Stop after N seconds (0 = run until Ctrl+C).")
    args = parser.parse_args()

    if not PG_PASSWORD:
        raise SystemExit("PG_PASSWORD is not set. Run: export PG_PASSWORD='<password>'")

    if args.reset and Path(CHECKPOINT_DIR).exists():
        shutil.rmtree(CHECKPOINT_DIR)

    spark = create_spark()

    enriched = clean_and_enrich(parse_trips(read_kafka(spark)))

    sinks = [
        ("trips", build_trips_stream(enriched), ["engine", "trip_id"], "append"),
        ("city_window_metrics", build_city_window_metrics(enriched),
         ["engine", "window_start", "city", "vehicle_type"], "update"),
        ("zone_demand", build_zone_demand(enriched),
         ["engine", "window_start", "city", "pickup_zone"], "update"),
    ]

    queries = []
    for table, df, keys, mode in sinks:
        q = (df.writeStream
             .queryName(f"spark_{table}")
             .outputMode(mode)
             .foreachBatch(make_upsert(table, keys))
             .option("checkpointLocation", f"{CHECKPOINT_DIR}/{table}")
             .trigger(processingTime=TRIGGER)
             .start())
        queries.append(q)
        print(f"Started query '{q.name}' -> {table} ({mode} mode)")

    print(f"Reading {KAFKA_TOPIC} from {KAFKA_BOOTSTRAP}, writing to {JDBC_URL}  (Ctrl+C to stop)")
    try:
        if args.timeout:
            spark.streams.awaitAnyTermination(args.timeout)
        else:
            spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\nStopping queries...")
    finally:
        for q in queries:
            q.stop()
        spark.stop()


if __name__ == "__main__":
    main()
