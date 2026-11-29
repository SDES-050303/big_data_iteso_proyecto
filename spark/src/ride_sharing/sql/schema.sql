-- ============================================================================
-- Ride-sharing streaming sink - PostgreSQL schema
-- Big Data Engineering | ITESO | Final Project - Part II
--
-- Both consumers (Spark and Flink) write to the SAME tables. The `engine`
-- column is part of every primary key, so the two pipelines never overwrite
-- each other and their results can be compared with plain SQL.
--
-- All timestamps are stored in UTC (TIMESTAMP without time zone).
--
-- Run:  psql -h <host> -U postgres -d ridesharing -f schema.sql
-- ============================================================================

-- 1) One row per trip (cleaned + enriched events) ----------------------------
CREATE TABLE IF NOT EXISTS trips (
    engine            VARCHAR(10)   NOT NULL CHECK (engine IN ('spark', 'flink')),
    trip_id           VARCHAR(36)   NOT NULL,
    event_time        TIMESTAMP     NOT NULL,
    city              VARCHAR(40)   NOT NULL,
    pickup_zone       VARCHAR(40)   NOT NULL,
    dropoff_zone      VARCHAR(40)   NOT NULL,
    pickup_lat        DOUBLE PRECISION,
    pickup_lon        DOUBLE PRECISION,
    dropoff_lat       DOUBLE PRECISION,
    dropoff_lon       DOUBLE PRECISION,
    driver_id         VARCHAR(10)   NOT NULL,
    passenger_id      VARCHAR(10)   NOT NULL,
    vehicle_type      VARCHAR(10)   NOT NULL CHECK (vehicle_type IN ('economy', 'comfort', 'xl', 'moto')),
    distance_km       DOUBLE PRECISION NOT NULL CHECK (distance_km >= 0),
    duration_min      DOUBLE PRECISION NOT NULL CHECK (duration_min >= 0),
    surge_multiplier  DOUBLE PRECISION NOT NULL CHECK (surge_multiplier >= 1),
    fare_mxn          NUMERIC(10, 2) NOT NULL CHECK (fare_mxn >= 0),
    fare_per_km       DOUBLE PRECISION,
    is_surge          BOOLEAN       NOT NULL,
    payment_method    VARCHAR(10)   NOT NULL CHECK (payment_method IN ('card', 'cash', 'wallet')),
    status            VARCHAR(10)   NOT NULL CHECK (status IN ('completed', 'cancelled')),
    driver_rating     SMALLINT      CHECK (driver_rating BETWEEN 1 AND 5),
    kafka_partition   INTEGER,
    kafka_offset      BIGINT,
    ingested_at       TIMESTAMP     NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (engine, trip_id)
);
CREATE INDEX IF NOT EXISTS idx_trips_city_time ON trips (city, event_time);

-- 2) Tumbling 1-minute window metrics per city and vehicle type ---------------
CREATE TABLE IF NOT EXISTS city_window_metrics (
    engine            VARCHAR(10)   NOT NULL CHECK (engine IN ('spark', 'flink')),
    window_start      TIMESTAMP     NOT NULL,
    window_end        TIMESTAMP     NOT NULL,
    city              VARCHAR(40)   NOT NULL,
    vehicle_type      VARCHAR(10)   NOT NULL,
    trips             BIGINT        NOT NULL CHECK (trips >= 0),
    completed_trips   BIGINT        NOT NULL,
    cancelled_trips   BIGINT        NOT NULL,
    revenue_mxn       NUMERIC(14, 2) NOT NULL,
    avg_fare_mxn      DOUBLE PRECISION,
    avg_distance_km   DOUBLE PRECISION,
    avg_duration_min  DOUBLE PRECISION,
    avg_surge         DOUBLE PRECISION,
    max_surge         DOUBLE PRECISION,
    avg_rating        DOUBLE PRECISION,
    updated_at        TIMESTAMP     NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (engine, window_start, city, vehicle_type),
    CHECK (window_end > window_start)
);

-- 3) Sliding 5-minute window (slides every minute) demand per pickup zone -----
CREATE TABLE IF NOT EXISTS zone_demand (
    engine            VARCHAR(10)   NOT NULL CHECK (engine IN ('spark', 'flink')),
    window_start      TIMESTAMP     NOT NULL,
    window_end        TIMESTAMP     NOT NULL,
    city              VARCHAR(40)   NOT NULL,
    pickup_zone       VARCHAR(40)   NOT NULL,
    requests          BIGINT        NOT NULL CHECK (requests >= 0),
    cancelled         BIGINT        NOT NULL,
    avg_surge         DOUBLE PRECISION,
    demand_level      VARCHAR(6)    NOT NULL CHECK (demand_level IN ('low', 'medium', 'high')),
    updated_at        TIMESTAMP     NOT NULL DEFAULT (now() AT TIME ZONE 'UTC'),
    PRIMARY KEY (engine, window_start, city, pickup_zone)
);

-- Staging tables used by the Spark consumer: each micro-batch is written here
-- with the JDBC data source, then merged into the real table with
-- INSERT ... ON CONFLICT ... DO UPDATE (upsert). Same columns, no primary key.
CREATE TABLE IF NOT EXISTS trips_stage_spark               (LIKE trips INCLUDING DEFAULTS);
CREATE TABLE IF NOT EXISTS city_window_metrics_stage_spark (LIKE city_window_metrics INCLUDING DEFAULTS);
CREATE TABLE IF NOT EXISTS zone_demand_stage_spark         (LIKE zone_demand INCLUDING DEFAULTS);
