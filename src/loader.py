from __future__ import annotations

import argparse
import csv
import logging
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import datetime
from pathlib import Path

from src import config

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = config.CLEAN_COLUMNS
INT_COLUMNS = ("year", "price_kzt", "mileage_km", "views")
FLOAT_COLUMNS = ("engine_volume_l",)
NOT_NULL_COLUMNS = ("listing_id", "url", "brand", "model", "price_kzt", "scraped_at")
VALID_CONDITIONS = {"new", "used"}

_UPSERT_SQL = f"""
INSERT INTO {config.LISTINGS_TABLE} (
    {", ".join(config.CLEAN_COLUMNS)}, first_loaded_at, last_loaded_at
) VALUES (
    {", ".join(":" + c for c in config.CLEAN_COLUMNS)}, :loaded_at, :loaded_at
)
ON CONFLICT(listing_id) DO UPDATE SET
    {", ".join(f"{c} = excluded.{c}" for c in config.CLEAN_COLUMNS if c != "listing_id")},
    last_loaded_at = excluded.last_loaded_at
"""


def _now() -> str:
    return datetime.now().isoformat(timespec="seconds")


@contextmanager
def connect(db_path: str | Path) -> Iterator[sqlite3.Connection]:
    """Open the database in a transaction; commit on success, roll back on error,
    and always close the file (important on Windows, where open files are locked)."""
    path = Path(db_path)
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path)
    try:
        conn.execute("PRAGMA foreign_keys = ON")
        with conn:
            yield conn
    finally:
        conn.close()


def init_db(db_path: str | Path, schema_path: str | Path = config.SCHEMA_PATH) -> None:
    """Create the tables and indexes from ``sql/schema.sql`` (safe to repeat)."""
    schema = Path(schema_path)
    if not schema.is_file():
        raise FileNotFoundError(f"Schema file not found: {schema}")
    with connect(db_path) as conn:
        conn.executescript(schema.read_text(encoding="utf-8"))
    logger.info("Schema applied to %s", db_path)



def _to_int(value: str) -> int:
    return int(float(value)) if "." in value else int(value)


def convert_row(raw: dict[str, str]) -> dict:
    """Convert one CSV row (all strings) to SQL-ready Python values.

    Empty strings become ``None``. Raises ``ValueError`` with a short reason if
    the row breaks a rule that the database would reject.
    """
    row: dict = {}
    for col in config.CLEAN_COLUMNS:
        value = (raw.get(col) or "").strip()
        if value == "" or value.lower() in {"nan", "none", "<na>"}:
            row[col] = None
        elif col in INT_COLUMNS:
            try:
                row[col] = _to_int(value)
            except ValueError:
                raise ValueError(f"{col} is not an integer: {value!r}") from None
        elif col in FLOAT_COLUMNS:
            try:
                row[col] = float(value)
            except ValueError:
                raise ValueError(f"{col} is not a number: {value!r}") from None
        else:
            row[col] = value

    for col in NOT_NULL_COLUMNS:
        if row[col] is None:
            raise ValueError(f"{col} is empty")
    if row["price_kzt"] <= 0:
        raise ValueError(f"price_kzt must be > 0, got {row['price_kzt']}")
    if row["year"] is not None and not 1960 <= row["year"] <= 2100:
        raise ValueError(f"year out of range: {row['year']}")
    if row["mileage_km"] is not None and row["mileage_km"] < 0:
        raise ValueError(f"mileage_km is negative: {row['mileage_km']}")
    if row["engine_volume_l"] is not None and row["engine_volume_l"] <= 0:
        raise ValueError(f"engine_volume_l must be > 0: {row['engine_volume_l']}")
    if row["views"] is not None and row["views"] < 0:
        raise ValueError(f"views is negative: {row['views']}")
    if row["condition"] is not None and row["condition"] not in VALID_CONDITIONS:
        raise ValueError(f"unknown condition: {row['condition']!r}")
    return row


def read_clean_csv(in_path: str | Path) -> list[dict[str, str]]:
    """Read the clean CSV as a list of string dicts and check the header."""
    path = Path(in_path)
    if not path.is_file():
        raise FileNotFoundError(f"Clean CSV not found: {path}")
    with path.open(encoding="utf-8-sig", newline="") as f:
        reader = csv.DictReader(f)
        missing = [c for c in REQUIRED_COLUMNS if c not in (reader.fieldnames or [])]
        if missing:
            raise ValueError(f"Clean CSV is missing columns: {missing}")
        return list(reader)


def record_run(
    db_path: str | Path,
    run_id: str,
    status: str,
    started_at: str | None = None,
    message: str | None = None,
    **counts: int | None,
) -> None:
    """Insert or update the ``pipeline_runs`` row for ``run_id``.

    ``counts`` may contain rows_scraped, rows_after_cleaning, rows_loaded,
    rows_inserted, rows_updated, rows_rejected. Missing values are kept as they
    were (COALESCE), so a 'failed' update does not erase earlier counts.
    """
    init_db(db_path)
    fields = ("rows_scraped", "rows_after_cleaning", "rows_loaded",
              "rows_inserted", "rows_updated", "rows_rejected")
    params = {f: counts.get(f) for f in fields}
    params.update(run_id=run_id, status=status, message=message,
                  started_at=started_at or _now(), finished_at=_now())
    sql = f"""
        INSERT INTO {config.RUNS_TABLE}
            (run_id, started_at, finished_at, {", ".join(fields)}, status, message)
        VALUES
            (:run_id, :started_at, :finished_at, {", ".join(":" + f for f in fields)}, :status, :message)
        ON CONFLICT(run_id) DO UPDATE SET
            finished_at = excluded.finished_at,
            {", ".join(f"{f} = COALESCE(excluded.{f}, {f})" for f in fields)},
            status = excluded.status,
            message = excluded.message
    """
    with connect(db_path) as conn:
        conn.execute(sql, params)
    logger.info("pipeline_runs: run_id=%s status=%s", run_id, status)


def run_loader(
    in_path: str,
    db_path: str,
    run_id: str | None = None,
    rows_scraped: int | None = None,
    started_at: str | None = None,
) -> int:
    """Load the clean CSV into ``car_listings``; return rows inserted + updated.

    ``run_id``, ``rows_scraped`` and ``started_at`` are optional and only used
    for the ``pipeline_runs`` record (Airflow passes them).
    Raises FileNotFoundError / ValueError on bad input or if no valid row is left.
    """
    run_id = run_id or f"manual__{datetime.now():%Y%m%dT%H%M%S}"
    started_at = started_at or _now()
    logger.info("Starting loader: in=%s db=%s run_id=%s", in_path, db_path, run_id)

    init_db(db_path)
    raw_rows = read_clean_csv(in_path)
    logger.info("Read %d rows from %s", len(raw_rows), in_path)

    good: dict[str, dict] = {}
    rejected = 0
    for line_no, raw in enumerate(raw_rows, start=2):  
        try:
            row = convert_row(raw)
        except ValueError as exc:
            rejected += 1
            if rejected <= 10:
                logger.warning("Rejected CSV line %d (listing_id=%s): %s",
                               line_no, raw.get("listing_id"), exc)
            continue
        good[row["listing_id"]] = row 
    if rejected:
        logger.warning("Rejected %d invalid rows in total", rejected)
    if not good:
        raise ValueError(f"No valid rows to load from {in_path}")

    loaded_at = _now()
    with connect(db_path) as conn:  
        ids = list(good)
        existing: set[str] = set()
        for i in range(0, len(ids), 500):  
            chunk = ids[i:i + 500]
            marks = ",".join("?" * len(chunk))
            existing.update(r[0] for r in conn.execute(
                f"SELECT listing_id FROM {config.LISTINGS_TABLE} WHERE listing_id IN ({marks})",
                chunk))
        conn.executemany(_UPSERT_SQL, [{**r, "loaded_at": loaded_at} for r in good.values()])
        total = conn.execute(f"SELECT COUNT(*) FROM {config.LISTINGS_TABLE}").fetchone()[0]

    updated = len(existing)
    inserted = len(good) - updated
    loaded = inserted + updated
    record_run(
        db_path, run_id, "success", started_at=started_at,
        rows_scraped=rows_scraped, rows_after_cleaning=len(raw_rows),
        rows_loaded=loaded, rows_inserted=inserted, rows_updated=updated,
        rows_rejected=rejected,
    )
    logger.info("Loaded %d rows into %s (%d inserted, %d updated, %d rejected); table now has %d rows",
                loaded, config.LISTINGS_TABLE, inserted, updated, rejected, total)
    return loaded



REPORT_QUERIES = {
    "Rows in car_listings": "SELECT COUNT(*) FROM car_listings",
    "Last 5 pipeline runs": (
        "SELECT run_id, status, rows_scraped, rows_after_cleaning, rows_loaded, "
        "rows_inserted, rows_updated, finished_at FROM pipeline_runs "
        "ORDER BY finished_at DESC LIMIT 5"
    ),
    "Sample rows": (
        "SELECT listing_id, brand, model, year, price_kzt, city, mileage_km, fuel_type "
        "FROM car_listings ORDER BY listing_id LIMIT 10"
    ),
    "Top 10 brands": (
        "SELECT brand, COUNT(*) AS n, CAST(AVG(price_kzt) AS INTEGER) AS avg_price_kzt "
        "FROM car_listings GROUP BY brand ORDER BY n DESC LIMIT 10"
    ),
    "Listings per city (top 10)": (
        "SELECT city, COUNT(*) AS n FROM car_listings GROUP BY city ORDER BY n DESC LIMIT 10"
    ),
    "New vs used": (
        "SELECT condition, COUNT(*) AS n, CAST(AVG(price_kzt) AS INTEGER) AS avg_price_kzt "
        "FROM car_listings GROUP BY condition"
    ),
}


def db_snapshot(db_path: str | Path) -> str:
    """Run a few fixed queries and return them as plain text (for logs/README)."""
    out = [f"Database snapshot: {db_path}  ({_now()})", ""]
    with connect(db_path) as conn:
        for title, sql in REPORT_QUERIES.items():
            cur = conn.execute(sql)
            header = [d[0] for d in cur.description]
            rows = cur.fetchall()
            out += [f"-- {title}", sql, " | ".join(header)]
            out += [" | ".join("NULL" if v is None else str(v) for v in r) for r in rows]
            out.append("")
    return "\n".join(out)


def main() -> None:
    logging.basicConfig(level=logging.INFO, format=config.LOG_FORMAT)
    p = argparse.ArgumentParser(description="Load clean Kolesa.kz listings into SQLite3")
    p.add_argument("--in-path", default=str(config.CLEAN_CSV), help="clean CSV to load")
    p.add_argument("--db-path", default=str(config.DB_PATH), help="SQLite database file")
    p.add_argument("--init-db", action="store_true", help="only create the tables and exit")
    p.add_argument("--report", action="store_true", help="print a snapshot of the database")
    args = p.parse_args()

    if args.init_db:
        init_db(args.db_path)
    elif args.report:
        print(db_snapshot(args.db_path))
    else:
        run_loader(args.in_path, args.db_path)


if __name__ == "__main__":
    main()
