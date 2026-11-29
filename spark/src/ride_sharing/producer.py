"""
Ride-sharing trip producer
==========================
Big Data Engineering | ITESO | Final Project - Part II

Simulates a ride-sharing platform (think Uber/DiDi) operating in three Mexican
cities and continuously publishes one JSON message per trip event to a Kafka
topic. The consumers (Spark Structured Streaming and Apache Flink) read this
topic, aggregate the trips in event-time windows and persist the results in
PostgreSQL.

Message key  : city (so all trips of a city land in the same partition)
Message value: JSON document (UTF-8), see build_trip() for the fields

Usage (inside the spark-notebook container, broker on the Docker network):
    python3 producer.py --broker kafka:9093 --topic ride-trips --rate 2

Usage (from the host):
    python3 producer.py --broker localhost:9092 --topic ride-trips --rate 2

Dependencies:
    pip install kafka-python
"""

import argparse
import json
import math
import random
import time
import uuid
from datetime import datetime, timedelta, timezone

from kafka import KafkaProducer

# ─────────────────────────────────────────────
# Domain catalog
# ─────────────────────────────────────────────
# Each city has a set of zones (neighbourhoods) with an approximate centre.
# Pickup/drop-off coordinates are generated around those centres.
CITIES = {
    "Guadalajara": {
        "weight": 0.45,
        "zones": {
            "Centro": (20.6767, -103.3475),
            "Chapultepec": (20.6736, -103.3700),
            "Providencia": (20.6930, -103.3890),
            "Zapopan Centro": (20.7214, -103.3918),
            "Andares": (20.7100, -103.4120),
            "Tlaquepaque": (20.6409, -103.3112),
            "ITESO": (20.6080, -103.4150),
            "Aeropuerto GDL": (20.5218, -103.3112),
        },
    },
    "CDMX": {
        "weight": 0.35,
        "zones": {
            "Centro Historico": (19.4326, -99.1332),
            "Roma Norte": (19.4194, -99.1610),
            "Condesa": (19.4120, -99.1740),
            "Polanco": (19.4330, -99.1900),
            "Coyoacan": (19.3500, -99.1620),
            "Santa Fe": (19.3590, -99.2590),
            "Aeropuerto AICM": (19.4361, -99.0719),
        },
    },
    "Monterrey": {
        "weight": 0.20,
        "zones": {
            "Centro MTY": (25.6714, -100.3090),
            "San Pedro": (25.6573, -100.4020),
            "Valle Oriente": (25.6400, -100.3170),
            "Cumbres": (25.7300, -100.3900),
            "Aeropuerto MTY": (25.7785, -100.1070),
        },
    },
}

# Pricing per vehicle type: base fare, per km, per minute (MXN), share of trips
VEHICLE_TYPES = {
    "economy": {"base": 12.0, "per_km": 6.5, "per_min": 1.8, "weight": 0.55},
    "comfort": {"base": 18.0, "per_km": 8.5, "per_min": 2.4, "weight": 0.20},
    "xl":      {"base": 25.0, "per_km": 11.0, "per_min": 3.0, "weight": 0.10},
    "moto":    {"base": 8.0,  "per_km": 4.0, "per_min": 1.2, "weight": 0.15},
}

PAYMENT_METHODS = {"card": 0.60, "cash": 0.25, "wallet": 0.15}
CANCELLATION_RATE = 0.10       # 10 % of the trips are cancelled
CANCELLATION_FEE = 25.0        # MXN charged when a trip is cancelled
LATE_EVENT_RATE = 0.05         # 5 % of the events arrive late (tests the watermark)
N_DRIVERS = 300
N_PASSENGERS = 5000


# ─────────────────────────────────────────────
# Helpers
# ─────────────────────────────────────────────
def weighted_choice(options: dict, key: str = None) -> str:
    """Pick a dict key using either the values (floats) or values[key] as weights."""
    names = list(options)
    weights = [options[n][key] if key else options[n] for n in names]
    return random.choices(names, weights=weights, k=1)[0]


def jitter(lat: float, lon: float, km: float = 1.2) -> tuple:
    """Return a random point within ~km kilometres of (lat, lon)."""
    dlat = random.uniform(-km, km) / 111.0
    dlon = random.uniform(-km, km) / (111.0 * math.cos(math.radians(lat)))
    return round(lat + dlat, 6), round(lon + dlon, 6)


def haversine_km(lat1, lon1, lat2, lon2) -> float:
    """Great-circle distance between two points, in km."""
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = math.radians(lat2 - lat1), math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def surge_multiplier() -> float:
    """Most trips have no surge; a few have dynamic pricing up to 2.5x."""
    roll = random.random()
    if roll < 0.70:
        return 1.0
    if roll < 0.92:
        return round(random.uniform(1.1, 1.6), 2)
    return round(random.uniform(1.6, 2.5), 2)


# ─────────────────────────────────────────────
# Trip generator
# ─────────────────────────────────────────────
def build_trip() -> dict:
    """Generate one coherent, random ride-sharing trip event."""
    city = weighted_choice(CITIES, "weight")
    zones = CITIES[city]["zones"]
    pickup_zone = random.choice(list(zones))
    dropoff_zone = random.choice([z for z in zones if z != pickup_zone])

    p_lat, p_lon = jitter(*zones[pickup_zone])
    d_lat, d_lon = jitter(*zones[dropoff_zone])

    # Road distance is ~30 % longer than the straight line
    distance_km = round(haversine_km(p_lat, p_lon, d_lat, d_lon) * 1.3, 2)
    avg_speed_kmh = random.uniform(15, 35)                      # city traffic
    duration_min = round(distance_km / avg_speed_kmh * 60 + random.uniform(1, 4), 1)

    vehicle_type = weighted_choice(VEHICLE_TYPES, "weight")
    price = VEHICLE_TYPES[vehicle_type]
    surge = surge_multiplier()
    status = "cancelled" if random.random() < CANCELLATION_RATE else "completed"

    if status == "completed":
        fare = (price["base"] + price["per_km"] * distance_km + price["per_min"] * duration_min) * surge
        fare_mxn = round(fare, 2)
        driver_rating = random.choices([5, 4, 3, 2, 1], weights=[60, 25, 9, 4, 2])[0]
    else:
        fare_mxn = CANCELLATION_FEE
        driver_rating = None

    # Event time = when the trip happened. A few events arrive late on purpose.
    event_time = datetime.now(timezone.utc)
    if random.random() < LATE_EVENT_RATE:
        event_time -= timedelta(seconds=random.randint(30, 150))

    return {
        "trip_id": str(uuid.uuid4()),
        "event_time": event_time.isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "event_time_ms": int(event_time.timestamp() * 1000),
        "city": city,
        "pickup_zone": pickup_zone,
        "dropoff_zone": dropoff_zone,
        "pickup_lat": p_lat,
        "pickup_lon": p_lon,
        "dropoff_lat": d_lat,
        "dropoff_lon": d_lon,
        "driver_id": f"D-{random.randint(1, N_DRIVERS):04d}",
        "passenger_id": f"P-{random.randint(1, N_PASSENGERS):05d}",
        "vehicle_type": vehicle_type,
        "distance_km": distance_km,
        "duration_min": duration_min,
        "surge_multiplier": surge,
        "fare_mxn": fare_mxn,
        "payment_method": weighted_choice(PAYMENT_METHODS),
        "status": status,
        "driver_rating": driver_rating,
    }


# ─────────────────────────────────────────────
# Producer
# ─────────────────────────────────────────────
def run_producer(args):
    producer = KafkaProducer(
        bootstrap_servers=args.broker,
        key_serializer=lambda k: k.encode("utf-8"),
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",          # wait for the broker to persist each message
        linger_ms=20,        # small batching window
        retries=5,
    )

    delay = 1.0 / args.rate if args.rate > 0 else 0
    print(f"Connected to broker : {args.broker}")
    print(f"Topic               : {args.topic}")
    print(f"Rate                : {args.rate} msg/s")
    print(f"Records to send     : {'unlimited' if args.records == 0 else args.records}")
    print("-" * 70)

    count = 0
    try:
        while args.records == 0 or count < args.records:
            trip = build_trip()
            meta = producer.send(args.topic, key=trip["city"], value=trip).get(timeout=10)
            count += 1
            print(
                f"[{count}] p{meta.partition}@{meta.offset} {trip['event_time']} "
                f"{trip['city']:<11} {trip['pickup_zone']:<16} -> {trip['dropoff_zone']:<16} "
                f"{trip['vehicle_type']:<7} {trip['status']:<9} ${trip['fare_mxn']:>8.2f} x{trip['surge_multiplier']}"
            )
            if delay:
                time.sleep(delay)
    except KeyboardInterrupt:
        print("\nStopped by user.")
    finally:
        producer.flush()
        producer.close()
        print(f"\nDone. Total trips sent: {count}")


# ─────────────────────────────────────────────
# CLI
# ─────────────────────────────────────────────
def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(description="Publish random ride-sharing trips to Kafka.")
    parser.add_argument("--broker", default="localhost:9092",
                        help="Kafka bootstrap server (default: localhost:9092; kafka:9093 inside Docker).")
    parser.add_argument("--topic", default="ride-trips", help="Kafka topic (default: ride-trips).")
    parser.add_argument("--rate", type=float, default=2.0,
                        help="Messages per second (default: 2). 0 = as fast as possible.")
    parser.add_argument("--records", type=int, default=0,
                        help="Number of trips to send. 0 = run until Ctrl+C (default: 0).")
    parser.add_argument("--seed", type=int, default=None, help="Random seed (optional, for reproducible runs).")
    return parser


def main():
    args = build_parser().parse_args()
    if args.seed is not None:
        random.seed(args.seed)
    run_producer(args)


if __name__ == "__main__":
    main()
