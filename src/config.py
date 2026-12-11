"""Paths and data quality rules for the NYC Taxi lakehouse pipeline."""
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
RAW_DIR = ROOT / "data" / "raw"
LAKE = ROOT / "data" / "lakehouse"
REPORTS = ROOT / "reports"

BRONZE_TRIPS = str(LAKE / "bronze" / "trips")
SILVER_TRIPS = str(LAKE / "silver" / "trips")
SILVER_REJECTS = str(LAKE / "silver" / "trips_rejected")
GOLD = LAKE / "gold"
GOLD_DIM_ZONE = str(GOLD / "dim_zone")
GOLD_FACT_TRIPS = str(GOLD / "fact_trips")
GOLD_DAILY = str(GOLD / "daily_metrics")
GOLD_HOURLY = str(GOLD / "hourly_demand")
GOLD_TOP_ZONES = str(GOLD / "top_pickup_zones")

ZONE_LOOKUP = str(RAW_DIR / "taxi_zone_lookup.csv")

# Silver-layer quality rules (a record failing any rule is quarantined).
MAX_TRIP_MILES = 100
MAX_TRIP_MINUTES = 360
MAX_FARE = 1000
MAX_PASSENGERS = 8
