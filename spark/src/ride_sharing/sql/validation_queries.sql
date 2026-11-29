-- ============================================================================
-- Validation queries for the streaming sink
-- Run them while the producer and consumers are running to watch the tables grow:
--   psql -U postgres -d ridesharing -f validation_queries.sql
-- ============================================================================

-- Q1. Rows persisted by each engine (re-run it: the numbers keep growing)
SELECT engine,
       COUNT(*)                 AS trips,
       MIN(event_time)          AS first_event,
       MAX(event_time)          AS last_event,
       MAX(ingested_at)         AS last_insert
FROM trips
GROUP BY engine
ORDER BY engine;

-- Q2. Latest closed 1-minute windows per city (GROUP BY over the persisted windows)
SELECT engine, window_start, city,
       SUM(trips)                              AS trips,
       SUM(cancelled_trips)                    AS cancelled,
       SUM(revenue_mxn)                        AS revenue_mxn,
       ROUND(AVG(avg_surge)::numeric, 3)       AS avg_surge
FROM city_window_metrics
WHERE window_start >= (SELECT MAX(window_start) FROM city_window_metrics) - INTERVAL '5 minutes'
GROUP BY engine, window_start, city
ORDER BY window_start DESC, engine, city;

-- Q3. Spark vs Flink: the same window must give the same numbers
SELECT s.window_start, s.city, s.vehicle_type,
       s.trips       AS spark_trips,  f.trips       AS flink_trips,
       s.revenue_mxn AS spark_revenue, f.revenue_mxn AS flink_revenue,
       (s.trips = f.trips AND s.revenue_mxn = f.revenue_mxn) AS match
FROM city_window_metrics s
JOIN city_window_metrics f
  ON f.window_start = s.window_start AND f.city = s.city AND f.vehicle_type = s.vehicle_type
WHERE s.engine = 'spark' AND f.engine = 'flink'
ORDER BY s.window_start DESC, s.city, s.vehicle_type
LIMIT 15;

-- Q4. Hot zones right now (sliding 5-minute windows)
SELECT engine, window_start, window_end, city, pickup_zone, requests, cancelled, avg_surge, demand_level
FROM zone_demand
WHERE demand_level = 'high'
ORDER BY window_end DESC, requests DESC
LIMIT 10;

-- Q5. Business view: revenue and cancellation rate per city and vehicle type (all trips so far)
SELECT city, vehicle_type,
       COUNT(*)                                                          AS trips,
       ROUND(100.0 * AVG((status = 'cancelled')::int), 1)                AS cancel_rate_pct,
       SUM(fare_mxn) FILTER (WHERE status = 'completed')                 AS revenue_mxn,
       ROUND(AVG(fare_per_km)::numeric, 2)                               AS avg_fare_per_km,
       ROUND(100.0 * AVG(is_surge::int), 1)                              AS surge_pct
FROM trips
WHERE engine = 'spark'
GROUP BY city, vehicle_type
ORDER BY revenue_mxn DESC;
