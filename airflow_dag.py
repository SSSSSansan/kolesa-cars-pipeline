from __future__ import annotations

import csv
import logging
import sys
from datetime import datetime, timedelta
from pathlib import Path

PROJECT_ROOT = Path(__file__).resolve().parent
if str(PROJECT_ROOT) not in sys.path:
    sys.path.insert(0, str(PROJECT_ROOT))

try:  # Airflow 3.x
    from airflow.sdk import dag, task
except ImportError:  # Airflow 2.x
    from airflow.decorators import dag, task

log = logging.getLogger("kolesa_pipeline")


def _setup_file_logging() -> None:
    """Also write pipeline logs to <repo>/logs/pipeline.log (proof of the run)."""
    from src import config

    config.LOGS_DIR.mkdir(parents=True, exist_ok=True)
    target = str(config.PIPELINE_LOG)
    for name in ("kolesa_pipeline", "src"):
        logger = logging.getLogger(name)
        logger.setLevel(logging.INFO)
        if not any(getattr(h, "baseFilename", None) == target for h in logger.handlers):
            handler = logging.FileHandler(target, encoding="utf-8")
            handler.setFormatter(logging.Formatter(config.LOG_FORMAT))
            logger.addHandler(handler)


def _on_task_failure(context) -> None:
    """Record a failed run in pipeline_runs (called after the last retry)."""
    try:
        from src import config
        from src.loader import record_run

        ti = context["task_instance"]
        error = context.get("exception")
        record_run(
            config.DB_PATH,
            run_id=context["dag_run"].run_id,
            status="failed",
            message=f"task {ti.task_id} failed: {error}"[:500],
        )
    except Exception:  
        log.exception("Could not record the failed run in pipeline_runs")


default_args = {
    "owner": "kolesa-team",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": _on_task_failure,
}


@dag(
    dag_id="kolesa_cars_pipeline",
    description="Kolesa.kz cars: scrape (Playwright) -> clean (pandas) -> load (SQLite3)",
    schedule="@daily",                    
    start_date=datetime(2026, 11, 1),
    catchup=False,
    max_active_runs=1,                    
    default_args=default_args,
    tags=["kolesa", "final-project"],
)
def kolesa_cars_pipeline():

    @task(execution_timeout=timedelta(minutes=30))
    def scrape() -> dict:
        """Open Kolesa.kz in headless Chromium and save a raw CSV."""
        _setup_file_logging()
        from src import config
        from src.scraper import run_scraper

        log.info("=== STEP 1/4 scrape: %s, max_pages=%d ===", config.SITE_URL, config.MAX_PAGES)
        raw_path = run_scraper(max_pages=config.MAX_PAGES, out_path=str(config.RAW_DIR),
                               min_rows=config.MIN_ROWS)
        with open(raw_path, encoding="utf-8-sig", newline="") as f:
            rows = sum(1 for _ in csv.reader(f)) - 1  
        log.info("Scraped %d rows -> %s", rows, raw_path)
        return {"raw_path": raw_path, "rows_scraped": rows}

    @task(execution_timeout=timedelta(minutes=10))
    def clean(scrape_result: dict) -> str:
        """Clean the raw CSV with pandas (Role B's cleaner)."""
        _setup_file_logging()
        from src import config
        from src.cleaner import run_cleaner

        log.info("=== STEP 2/4 clean: %s ===", scrape_result["raw_path"])
        clean_path = run_cleaner(scrape_result["raw_path"], str(config.CLEAN_CSV))
        log.info("Clean CSV ready: %s", clean_path)
        return clean_path

    @task(execution_timeout=timedelta(minutes=10))
    def load(clean_path: str, scrape_result: dict, **context) -> int:
        """Upsert the clean rows into SQLite and write a pipeline_runs row."""
        _setup_file_logging()
        from src import config
        from src.loader import run_loader

        dag_run = context["dag_run"]
        started = dag_run.start_date.isoformat(timespec="seconds") if dag_run.start_date else None
        log.info("=== STEP 3/4 load: %s -> %s ===", clean_path, config.DB_PATH)
        loaded = run_loader(clean_path, str(config.DB_PATH), run_id=dag_run.run_id,
                            rows_scraped=scrape_result["rows_scraped"], started_at=started)
        log.info("Loaded %d rows into %s", loaded, config.LISTINGS_TABLE)
        return loaded

    @task(retries=0)
    def validate(loaded: int, **context) -> None:
        """Fail loudly if the database does not hold enough data."""
        _setup_file_logging()
        import sqlite3

        from src import config
        from src.loader import db_snapshot

        log.info("=== STEP 4/4 validate ===")
        run_id = context["dag_run"].run_id
        conn = sqlite3.connect(config.DB_PATH)
        try:
            total = conn.execute(f"SELECT COUNT(*) FROM {config.LISTINGS_TABLE}").fetchone()[0]
            run = conn.execute(
                f"SELECT status, rows_scraped, rows_after_cleaning, rows_loaded "
                f"FROM {config.RUNS_TABLE} WHERE run_id = ?", (run_id,)).fetchone()
        finally:
            conn.close()

        log.info("Rows loaded in this run: %d; rows in %s: %d", loaded, config.LISTINGS_TABLE, total)
        if run is None or run[0] != "success":
            raise ValueError(f"No successful pipeline_runs row for run_id={run_id}: {run}")
        if loaded < config.MIN_ROWS or total < config.MIN_ROWS:
            raise ValueError(f"Too few rows: loaded={loaded}, total={total}, need >= {config.MIN_ROWS}")

        config.DB_SNAPSHOT.write_text(db_snapshot(config.DB_PATH), encoding="utf-8")
        log.info("DB snapshot saved to %s", config.DB_SNAPSHOT)
        log.info("Pipeline finished OK: run_id=%s, scraped=%s, cleaned=%s, loaded=%s, table total=%d",
                 run_id, run[1], run[2], run[3], total)

    scraped = scrape()
    cleaned = clean(scraped)
    loaded = load(cleaned, scraped)
    validate(loaded)


kolesa_cars_pipeline()
