import json
import random
import time
from datetime import datetime, timedelta, timezone
from pprint import pprint

from confluent_kafka import Producer

## CONFIGS

CITIES = [
    {
        "city": "Hyderabad",
        "country": "India",
        "currency": "INR",
        "fare_per_km": (10, 18),
        "weight": 3,
        "zones": [
            {"name": "hitech", "type": "business", "weight": 5},
            {"name": "madhapur", "type": "business", "weight": 4},
            {"name": "gachibowli", "type": "business", "weight": 4},
            {"name": "kondapur", "type": "residential", "weight": 3},
            {"name": "secunderabad", "type": "mixed", "weight": 3},
            {"name": "airport", "type": "transport", "weight": 2},
            {"name": "kukatpally", "type": "residential", "weight": 2},
            {"name": "lb_nagar", "type": "residential", "weight": 1},
        ],
    },
    {
        "city": "Bangalore",
        "country": "India",
        "currency": "INR",
        "fare_per_km": (12, 20),
        "weight": 4,
        "zones": [
            {"name": "koramangala", "type": "business", "weight": 5},
            {"name": "indiranagar", "type": "mixed", "weight": 4},
            {"name": "whitefield", "type": "business", "weight": 4},
            {"name": "mg_road", "type": "mixed", "weight": 3},
            {"name": "hebbal", "type": "residential", "weight": 3},
            {"name": "airport", "type": "transport", "weight": 2},
            {"name": "electronic_city", "type": "business", "weight": 3},
            {"name": "jp_nagar", "type": "residential", "weight": 2},
        ],
    },
    {
        "city": "Mumbai",
        "country": "India",
        "currency": "INR",
        "fare_per_km": (14, 22),
        "weight": 5,
        "zones": [
            {"name": "bandra", "type": "mixed", "weight": 5},
            {"name": "andheri", "type": "business", "weight": 5},
            {"name": "dadar", "type": "mixed", "weight": 4},
            {"name": "powai", "type": "business", "weight": 4},
            {"name": "worli", "type": "business", "weight": 3},
            {"name": "airport", "type": "transport", "weight": 2},
            {"name": "borivali", "type": "residential", "weight": 3},
            {"name": "thane", "type": "residential", "weight": 2},
        ],
    },
    {
        "city": "Delhi",
        "country": "India",
        "currency": "INR",
        "fare_per_km": (11, 19),
        "weight": 5,
        "zones": [
            {"name": "connaught_place", "type": "business", "weight": 5},
            {"name": "gurgaon", "type": "business", "weight": 5},
            {"name": "noida", "type": "business", "weight": 4},
            {"name": "dwarka", "type": "residential", "weight": 3},
            {"name": "saket", "type": "mixed", "weight": 3},
            {"name": "airport", "type": "transport", "weight": 2},
            {"name": "rohini", "type": "residential", "weight": 2},
            {"name": "laxmi_nagar", "type": "mixed", "weight": 2},
        ],
    },
    {
        "city": "Chennai",
        "country": "India",
        "currency": "INR",
        "fare_per_km": (10, 17),
        "weight": 2,
        "zones": [
            {"name": "t_nagar", "type": "mixed", "weight": 5},
            {"name": "anna_nagar", "type": "residential", "weight": 4},
            {"name": "omr", "type": "business", "weight": 4},
            {"name": "velachery", "type": "mixed", "weight": 3},
            {"name": "airport", "type": "transport", "weight": 2},
            {"name": "tambaram", "type": "residential", "weight": 2},
        ],
    },
]

RIDE_TYPES = ["mini", "sedan", "auto", "bike", "suv"]
RIDE_TYPE_WEIGHTS = [35, 25, 20, 10, 10]
RIDE_TYPE_FARE_FACTOR = {
    "mini": 1.0,
    "sedan": 1.5,
    "auto": 0.7,
    "bike": 0.5,
    "suv": 2.0,
}

PAYMENT_METHODS = ["upi", "cash", "card", "wallet"]
PAYMENT_WEIGHTS = [50, 20, 20, 10]

PROMO_CODES = [None, None, None, None, "FIRST10", "SAVE20", "PEAK15", "NEWUSER"]

CANCEL_REASONS_AFTER_ASSIGN = [
    "driver_too_far",
    "changed_plans",
    "found_alternative",
    "waited_too_long",
    "wrong_pickup",
    "app_issue",
]

CANCEL_REASONS_DURING_RIDE = [
    "route_dispute",
    "driver_behaviour",
    "emergency",
    "app_issue",
]

APP_VERSIONS = ["4.1.0", "4.2.1", "4.3.0", "4.3.2", "4.4.0"]
APP_PLATFORMS = ["android", "ios"]
APP_PLATFORM_WEIGHTS = [65, 35]
DEVICE_MODELS = {
    "android": [
        "Samsung Galaxy S23",
        "Redmi Note 12",
        "OnePlus 11",
        "Pixel 7",
        "Realme 10",
        "Vivo V27",
    ],
    "ios": ["iPhone 14", "iPhone 13", "iPhone 12", "iPhone SE", "iPhone 15 Pro"],
}


## KAFKA PRODUCER


## TIME OF DAY BUCKETS
TIME_BUCKETS = {
    range(0, 5): {
        "label": "late_night",
        "demand_factor": 0.25,
        "cancel_boost": 0.01,
        "traffic_factor": 0.6,
        "driver_factor": 0.4,
    },
    range(5, 7): {
        "label": "early_morning",
        "demand_factor": 0.6,
        "cancel_boost": 0.01,
        "traffic_factor": 0.7,
        "driver_factor": 0.6,
    },
    range(7, 10): {
        "label": "morning_peak",
        "demand_factor": 1.9,
        "cancel_boost": 0.06,
        "traffic_factor": 1.5,
        "driver_factor": 1.2,
    },
    range(10, 13): {
        "label": "late_morning",
        "demand_factor": 0.8,
        "cancel_boost": 0.02,
        "traffic_factor": 1.0,
        "driver_factor": 1.0,
    },
    range(13, 16): {
        "label": "afternoon",
        "demand_factor": 0.7,
        "cancel_boost": 0.02,
        "traffic_factor": 0.9,
        "driver_factor": 0.9,
    },
    range(16, 20): {
        "label": "evening_peak",
        "demand_factor": 2.1,
        "cancel_boost": 0.07,
        "traffic_factor": 1.6,
        "driver_factor": 1.3,
    },
    range(20, 22): {
        "label": "night",
        "demand_factor": 1.2,
        "cancel_boost": 0.03,
        "traffic_factor": 1.1,
        "driver_factor": 1.0,
    },
    range(22, 24): {
        "label": "late_night_2",
        "demand_factor": 0.5,
        "cancel_boost": 0.02,
        "traffic_factor": 0.7,
        "driver_factor": 0.7,
    },
}

DISTANCE_RANGES = {
    "short": (1.5, 6.0),
    "medium": (6.0, 15.0),
    "long": (15.0, 42.0),
}

CANCEL_PROB_AFTER_ASSIGN = 0.12
CANCEL_PROB_DURING_RIDE = 0.04

## STABLE ENTITY POOLS

NUM_DRIVERS = 1000
NUM_USERS = 20000

FIRST_NAMES = [
    "Ravi",
    "Suresh",
    "Mohan",
    "Ajay",
    "Pradeep",
    "Venkat",
    "Arun",
    "Kiran",
    "Deepak",
    "Rajesh",
    "Santosh",
    "Naresh",
]

LAST_NAMES = [
    "Kumar",
    "Singh",
    "Rao",
    "Das",
    "Sharma",
    "Nair",
    "Reddy",
    "Patel",
    "Gupta",
    "Mehta",
]


def generate_driver_name():
    return f"{random.choice(FIRST_NAMES)} {random.choice(LAST_NAMES)}"


DRIVER_POOL = []
for i in range(1, NUM_DRIVERS + 1):
    city_info = random.choice(CITIES)
    DRIVER_POOL.append(
        {
            "driver_id": f"D{i:04d}",
            "driver_name": f"{generate_driver_name()} #{i}",
            "home_city": city_info["city"],
            "vehicle_type": random.choice(RIDE_TYPES),
            "rating_base": round(random.uniform(3.5, 5.0), 1),
            "experience_yr": random.randint(1, 8),
            "is_premium": random.random() < 0.2,
        }
    )

USER_POOL = []
for i in range(1, NUM_USERS + 1):
    city_info = random.choice(CITIES)
    USER_POOL.append(
        {
            "user_id": f"U{i:05d}",
            "home_city": city_info["city"],
            "user_tier": random.choices(
                ["bronze", "silver", "gold", "platinum"], weights=[50, 30, 15, 5]
            )[0],
            "signup_days_ago": random.randint(1, 1800),
            "platform": random.choices(APP_PLATFORMS, APP_PLATFORM_WEIGHTS)[0],
        }
    )


## HELPERS


def weighted_zone_choice(zones):
    return random.choices(
        [z["name"] for z in zones], weights=[z["weight"] for z in zones]
    )[0]


def get_time_bucket(dt):
    for hour_range, bucket in TIME_BUCKETS.items():
        if dt.hour in hour_range:
            return bucket
    return list(TIME_BUCKETS.values())[3]


def classify_trip(pickup_zone, drop_zone):
    if "airport" in (pickup_zone, drop_zone):
        return "long"
    if pickup_zone[:3] == drop_zone[:3]:
        return "short"
    return "medium"


def compute_demand_supply(time_bucket, zone_type):
    factor = time_bucket["demand_factor"]
    driver_factor = time_bucket["driver_factor"]
    zone_boost = {"business": 1.4, "transport": 1.2, "mixed": 1.0, "residential": 0.7}
    z_boost = zone_boost.get(zone_type, 1.0)
    active_rides = int(random.randint(5, 35) * factor * z_boost)
    available_drivers = max(1, int(random.randint(5, 30) * driver_factor))
    ratio = round(active_rides / available_drivers, 2)
    return active_rides, available_drivers, ratio


def compute_surge(ratio, time_bucket):
    base = (
        2.8
        if ratio > 5.0
        else (
            2.3
            if ratio > 4.0
            else (
                1.8
                if ratio > 3.0
                else 1.4 if ratio > 2.0 else 1.2 if ratio > 1.5 else 1.0
            )
        )
    )
    bump = 0.3 if time_bucket["label"] in ("morning_peak", "evening_peak") else 0.0
    return round(min(base + bump, 3.5), 2)


def iso(ts):
    return ts.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def random_time(base, seconds):
    return base + timedelta(seconds=seconds)


## Simulated Clock - Advances 60 seconds every time a new event is generated.
## Helps simulate cross-timezone and multi-day event processing.

_sim_clock = datetime.now(timezone.utc).replace(
    hour=0, minute=0, second=0, microsecond=0
)
_sim_step_sec = 60  # seconds of sim time to advance per ride — set by run_multiday()


def sim_now():
    """Returns current sim datetime and advances the clock by _sim_step_sec."""
    global _sim_clock
    t = _sim_clock
    _sim_clock = _sim_clock + timedelta(seconds=_sim_step_sec)
    return t


## Main Generator

ride_counter = 1


def generate_ride_events(use_sim_clock=True):
    global ride_counter

    ride_id = f"R{ride_counter:07d}"
    ride_counter += 1

    base_time = sim_now() if use_sim_clock else datetime.now(timezone.utc)
    time_bucket = get_time_bucket(base_time)

    # --- Entities ---
    city_info = random.choices(CITIES, weights=[c["weight"] for c in CITIES])[0]
    zones = city_info["zones"]

    pickup_zone_name = weighted_zone_choice(zones)
    drop_zone_name = weighted_zone_choice(
        [z for z in zones if z["name"] != pickup_zone_name]
    )
    pickup_zone_meta = next(z for z in zones if z["name"] == pickup_zone_name)
    drop_zone_meta = next(z for z in zones if z["name"] == drop_zone_name)

    city_drivers = [d for d in DRIVER_POOL if d["home_city"] == city_info["city"]]
    driver = random.choice(city_drivers if city_drivers else DRIVER_POOL)

    city_users = [u for u in USER_POOL if u["home_city"] == city_info["city"]]
    user = random.choice(city_users if city_users else USER_POOL)

    ride_type = random.choices(RIDE_TYPES, weights=RIDE_TYPE_WEIGHTS)[0]
    platform = user["platform"]
    app_version = random.choice(APP_VERSIONS)
    device_model = random.choice(DEVICE_MODELS[platform])
    payment_method = random.choices(PAYMENT_METHODS, weights=PAYMENT_WEIGHTS)[0]
    promo_code = random.choice(PROMO_CODES)

    promo_discount_pct = 0
    if promo_code:
        promo_discount_pct = int("".join(filter(str.isdigit, promo_code)) or 0)

    # --- Trip geometry ---
    trip_class = classify_trip(pickup_zone_name, drop_zone_name)
    distance_km = round(random.uniform(*DISTANCE_RANGES[trip_class]), 2)
    duration_min = round(
        distance_km * random.uniform(2.5, 4.0) * time_bucket["traffic_factor"], 1
    )

    # --- Demand / supply ---
    active_rides, available_drivers, ratio = compute_demand_supply(
        time_bucket, pickup_zone_meta["type"]
    )
    surge_multiplier = compute_surge(ratio, time_bucket)

    # --- Fares ---
    lo, hi = city_info["fare_per_km"]
    base_fare = round(
        distance_km * random.uniform(lo, hi) * RIDE_TYPE_FARE_FACTOR[ride_type], 2
    )
    surge_fare = round(base_fare * surge_multiplier, 2)
    discount_amt = round(surge_fare * promo_discount_pct / 100, 2)
    final_fare = round(surge_fare - discount_amt, 2)
    platform_fee = round(final_fare * 0.20, 2)
    driver_earning = round(final_fare - platform_fee, 2)

    # --- Cancel probability ---
    cancel_prob = CANCEL_PROB_AFTER_ASSIGN + time_bucket["cancel_boost"]
    if user["user_tier"] in ("gold", "platinum"):
        cancel_prob *= 0.7

    # --- Partition + BI date fields (the fix for trend analytics) ---
    ride_date = base_time.strftime("%Y-%m-%d")
    ride_hour = base_time.hour
    week_number = base_time.isocalendar()[1]
    day_of_week = base_time.strftime("%A")  # Monday, Tuesday…
    is_weekend = base_time.weekday() >= 5  # True/False
    month = base_time.strftime("%B")  # January…
    ingestion_ts = iso(datetime.now(timezone.utc))

    # Shared base fields included in every event
    def base_fields():
        return {
            "event_version": "1.0",
            "ingestion_ts": ingestion_ts,
            "ride_date": ride_date,
            "ride_hour": ride_hour,
            "week_number": week_number,
            "day_of_week": day_of_week,
            "is_weekend": is_weekend,
            "month": month,
            "ride_id": ride_id,
            "city": city_info["city"],
            "country": city_info["country"],
            "currency": city_info["currency"],
        }

    events = []

    # ── 1. ride_requested ─────────────────────────────────────────
    t1 = base_time
    events.append(
        {
            "event_type": "ride_requested",
            **base_fields(),
            "timestamp": iso(t1),
            "user_id": user["user_id"],
            "pickup_zone": pickup_zone_name,
            "pickup_zone_type": pickup_zone_meta["type"],
            "drop_zone": drop_zone_name,
            "drop_zone_type": drop_zone_meta["type"],
            "trip_class": trip_class,
            "ride_type": ride_type,
            "time_of_day": time_bucket["label"],
            "payment_method": payment_method,
            "promo_code": promo_code,
            "active_rides_in_zone": active_rides,
            "available_drivers": available_drivers,
            "demand_supply_ratio": ratio,
            "surge_multiplier": surge_multiplier,
            "user_tier": user["user_tier"],
            "user_signup_days_ago": user["signup_days_ago"],
            "platform": platform,
            "app_version": app_version,
            "device_model": device_model,
        }
    )

    # ── 2. driver_assigned ────────────────────────────────────────
    assign_delay = (
        random.randint(5, 25)
        if time_bucket["label"] in ("morning_peak", "evening_peak")
        else random.randint(8, 50)
    )
    t2 = random_time(t1, assign_delay)

    events.append(
        {
            "event_type": "driver_assigned",
            **base_fields(),
            "timestamp": iso(t2),
            "user_id": user["user_id"],
            "driver_id": driver["driver_id"],
            "driver_name": driver["driver_name"],
            "pickup_zone": pickup_zone_name,
            "ride_type": ride_type,
            "time_of_day": time_bucket["label"],
            "wait_time_sec": assign_delay,
            "driver_rating": driver["rating_base"],
            "driver_exp_years": driver["experience_yr"],
            "is_premium_driver": driver["is_premium"],
        }
    )

    # ── cancel after assignment ───────────────────────────────────
    if random.random() < cancel_prob:
        t_cancel = random_time(t2, random.randint(5, 90))
        events.append(
            {
                "event_type": "ride_cancelled",
                **base_fields(),
                "timestamp": iso(t_cancel),
                "user_id": user["user_id"],
                "driver_id": driver["driver_id"],
                "pickup_zone": pickup_zone_name,
                "pickup_zone_type": pickup_zone_meta["type"],
                "ride_type": ride_type,
                "time_of_day": time_bucket["label"],
                "cancel_stage": "after_assignment",
                "cancel_reason": random.choice(CANCEL_REASONS_AFTER_ASSIGN),
                "user_tier": user["user_tier"],
                "surge_at_cancel": surge_multiplier,
                "platform": platform,
            }
        )
        return events

    # ── 3. ride_started ───────────────────────────────────────────
    pickup_wait = (
        random.randint(60, 160) if driver["is_premium"] else random.randint(90, 240)
    )
    t3 = random_time(t2, pickup_wait)

    events.append(
        {
            "event_type": "ride_started",
            **base_fields(),
            "timestamp": iso(t3),
            "user_id": user["user_id"],
            "driver_id": driver["driver_id"],
            "pickup_zone": pickup_zone_name,
            "drop_zone": drop_zone_name,
            "ride_type": ride_type,
            "time_of_day": time_bucket["label"],
            "pickup_wait_sec": pickup_wait,
            "distance_km": distance_km,
            "trip_class": trip_class,
        }
    )

    # ── cancel during ride ────────────────────────────────────────
    if random.random() < CANCEL_PROB_DURING_RIDE:
        t_cancel = random_time(t3, random.randint(60, 360))
        events.append(
            {
                "event_type": "ride_cancelled",
                **base_fields(),
                "timestamp": iso(t_cancel),
                "user_id": user["user_id"],
                "driver_id": driver["driver_id"],
                "pickup_zone": pickup_zone_name,
                "pickup_zone_type": pickup_zone_meta["type"],
                "ride_type": ride_type,
                "time_of_day": time_bucket["label"],
                "cancel_stage": "during_ride",
                "cancel_reason": random.choice(CANCEL_REASONS_DURING_RIDE),
                "user_tier": user["user_tier"],
                "surge_at_cancel": surge_multiplier,
                "platform": platform,
            }
        )
        return events

    # ── 4. ride_completed ─────────────────────────────────────────
    ride_duration_sec = int(duration_min * 60)
    t4 = random_time(t3, ride_duration_sec)

    rider_rating = (
        round(random.uniform(3.0, 5.0), 1) if random.random() < 0.65 else None
    )
    driver_rating_given = (
        round(random.uniform(3.5, 5.0), 1) if random.random() < 0.80 else None
    )

    events.append(
        {
            "event_type": "ride_completed",
            **base_fields(),
            "timestamp": iso(t4),
            "user_id": user["user_id"],
            "driver_id": driver["driver_id"],
            "driver_name": driver["driver_name"],
            "pickup_zone": pickup_zone_name,
            "pickup_zone_type": pickup_zone_meta["type"],
            "drop_zone": drop_zone_name,
            "drop_zone_type": drop_zone_meta["type"],
            "trip_class": trip_class,
            "ride_type": ride_type,
            "time_of_day": time_bucket["label"],
            "payment_method": payment_method,
            "promo_code": promo_code,
            "platform": platform,
            "app_version": app_version,
            "distance_km": distance_km,
            "duration_min": duration_min,
            "total_time_sec": int((t4 - t1).total_seconds()),
            "wait_time_sec": int((t3 - t1).total_seconds()),
            "ride_time_sec": ride_duration_sec,
            "base_fare": base_fare,
            "surge_multiplier": surge_multiplier,
            "surge_fare": surge_fare,
            "promo_discount_pct": promo_discount_pct,
            "discount_amt": discount_amt,
            "final_fare": final_fare,
            "platform_fee": platform_fee,
            "driver_earning": driver_earning,
            "active_rides_in_zone": active_rides,
            "available_drivers": available_drivers,
            "demand_supply_ratio": ratio,
            "rider_rating_given": rider_rating,
            "driver_rating_given": driver_rating_given,
            "driver_exp_years": driver["experience_yr"],
            "is_premium_driver": driver["is_premium"],
            "user_tier": user["user_tier"],
            "user_signup_days_ago": user["signup_days_ago"],
        }
    )

    return events


def run_simulation(n=10, delay=0.2, use_sim_clock=True):
    start_ts = time.perf_counter()  # ✅ start timing

    print(f"{'='*65}")
    print(f"  Ride Simulator → Local  |  {n} rides")
    print(f"{'='*65}\n")

    total_events = 0
    cancelled = 0
    completed = 0

    for i in range(n):
        ride_events = generate_ride_events(use_sim_clock=use_sim_clock)
        last_type = ride_events[-1]["event_type"]

        if last_type == "ride_cancelled":
            cancelled += 1
        elif last_type == "ride_completed":
            completed += 1

        for event in ride_events:
            total_events += 1

        if (i + 1) % 100 == 0:
            print(
                f"  [{i+1:>5}/{n}]  events={total_events}  "
                f"completed={completed}  cancelled={cancelled}"
            )

        time.sleep(delay)

    elapsed_sec = time.perf_counter() - start_ts  # ✅ end timing

    print(f"\n{'='*65}")
    print(f"  Done. {n} rides → {total_events} events")
    print(
        f"  completed={completed}  cancelled={cancelled}  "
        f"cancel_rate={cancelled/n*100:.1f}%"
    )
    print(f"  Time taken: {elapsed_sec:.2f} seconds")
    print(f"  Throughput: {n/elapsed_sec:.2f} rides/sec")
    print(f"              {total_events/elapsed_sec:.2f} events/sec")
    print(f"{'='*65}")


def run_multiday(days=7, rides_per_day=1440, delay=0.01):
    """
    Simulates `days` worth of ride data starting from `days` ago.

    rides_per_day=1440 → 1 ride per simulated minute → full 24hr curve.
    The sim clock advances (86400 / rides_per_day) seconds per ride,
    so regardless of rides_per_day the full day is always covered.
    """
    global _sim_clock, _sim_step_sec

    # FIX: step auto-adjusts so full 24hrs is always covered per day
    _sim_step_sec = 86400 // rides_per_day

    # FIX: start from `days` ago — clock advances forward, never wraps
    _sim_clock = datetime.now(timezone.utc).replace(
        hour=0, minute=0, second=0, microsecond=0
    ) - timedelta(days=days)

    total_rides = days * rides_per_day

    print(f"{'='*65}")
    print(f"  Multi-day simulation")
    print(f"  {days} days x {rides_per_day} rides/day = {total_rides} rides")
    print(f"  Sim step: {_sim_step_sec}s per ride")
    print(
        f"  Date range: {_sim_clock.date()} → " f"{(datetime.now(timezone.utc)).date()}"
    )
    print(f"{'='*65}\n")

    run_simulation(n=total_rides, delay=delay, use_sim_clock=True)


if __name__ == "__main__":
    run_multiday(days=7, rides_per_day=1440, delay=0.10)
