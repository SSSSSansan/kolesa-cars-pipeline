from __future__ import annotations

import os
from pathlib import Path

PROJECT_ROOT = Path(os.environ.get("KOLESA_PROJECT_ROOT", Path(__file__).resolve().parents[1]))

DATA_DIR = PROJECT_ROOT / "data"
RAW_DIR = Path(os.environ.get("KOLESA_RAW_DIR", DATA_DIR / "raw"))
PROCESSED_DIR = Path(os.environ.get("KOLESA_PROCESSED_DIR", DATA_DIR / "processed"))
CLEAN_CSV = PROCESSED_DIR / "listings_clean.csv"
DB_PATH = Path(os.environ.get("KOLESA_DB_PATH", DATA_DIR / "output.db"))

SQL_DIR = PROJECT_ROOT / "sql"
SCHEMA_PATH = SQL_DIR / "schema.sql"

LOGS_DIR = Path(os.environ.get("KOLESA_LOGS_DIR", PROJECT_ROOT / "logs"))
PIPELINE_LOG = LOGS_DIR / "pipeline.log"
DB_SNAPSHOT = LOGS_DIR / "db_snapshot.txt"

SITE_URL = "https://kolesa.kz/cars/"
MAX_PAGES = int(os.environ.get("KOLESA_MAX_PAGES", 40))
MIN_ROWS = 200  

# Table names
LISTINGS_TABLE = "car_listings"
RUNS_TABLE = "pipeline_runs"

CLEAN_COLUMNS = [
    "listing_id", "url", "brand", "model", "year", "price_kzt", "city",
    "mileage_km", "engine_volume_l", "fuel_type", "transmission", "body_type",
    "posted_date", "scraped_at", "condition", "views",
]

LOG_FORMAT = "%(asctime)s %(levelname)s %(name)s: %(message)s"
