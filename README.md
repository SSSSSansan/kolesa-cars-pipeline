# Kolesa.kz Cars — Data Pipeline

## 1. Project overview

An end-to-end mini data pipeline that collects used and new car listings from
[Kolesa.kz](https://kolesa.kz/cars/) (a car classifieds site in Kazakhstan),
cleans them, stores them in a SQLite3 database and runs the whole
process daily with Apache Airflow.

```
Kolesa.kz/cars  ──(Playwright)──>  raw CSV  ──(pandas)──>  clean CSV  ──(sqlite3)──>  data/output.db
   scraper.py                     data/raw/   cleaner.py   data/processed/  loader.py
        \__________________ orchestrated by an Apache Airflow DAG (daily) __________________/
```

| Stage | Module | Input | Output |
|---|---|---|---|
| Scrape (A: Saniya) | `src/scraper.py` | `https://kolesa.kz/cars/` | `data/raw/listings_<YYYYMMDD_HHMMSS>.csv` |
| Clean (B: Aray) | `src/cleaner.py` | raw CSV | `data/processed/listings_clean.csv` |
| Load (C: Aigerim) | `src/loader.py` | clean CSV | `car_listings` table in `data/output.db` |

## 2. Website description

**Source:** <https://kolesa.kz/cars/> — car classifieds for all of Kazakhstan.

**Why it is a dynamic site:**
- The listing cards are present in the HTML, but parts of each card are filled
  in by JavaScript after the page loads (for example, the view counter is `0`
  in the raw HTML and gets its real value only in the browser). Card images are
  lazy-loaded while scrolling.
- The scraper therefore uses a real headless browser (Playwright + Chromium):
  it waits for the cards to appear, scrolls the page down step by step and
  waits for network activity to settle before reading the DOM.

**How listings are loaded:**
- Classic pagination, not infinite scroll: `/cars/`, `/cars/?page=2`, …
  (the pager shows up to page 1000).
- Each page has **20 listing cards** (`div.a-card[data-id]`). Ad blocks between
  cards have no `data-id` and are skipped.
- The default sort order is **reshuffled on every request** (promoted listings
  rotate). Two requests for the same page return mostly different listings, so
  some pages contain only listings that were already collected. The scraper
  de-duplicates by `listing_id` and keeps going; that is why 40 pages are
  scraped by default to reach 500+ unique rows.

**Fields taken from each card:**

| Field | CSS selector |
|---|---|
| listing ID | `data-id` attribute of `div.a-card` |
| URL | `a.a-card__link` (query string removed) |
| title (brand, model, sometimes trim) | `.a-card__title` |
| price | `.a-card__price` |
| short description (year, body, engine, fuel, gearbox, mileage, …) | `.a-card__description` |
| city | `.a-card__param:not(.a-card__param--date)` |
| date | `.a-card__param--date` |
| views | `.a-card__views` |

All selectors are kept in one `SELECTORS` dict at the top of `src/scraper.py`.

**Politeness and anti-bot handling:**
- `robots.txt` allows `/cars/` and `/a/show/`; the scraper does not touch
  disallowed paths such as `/ajax/`.
- Random 1–3 s delay between pages, a realistic desktop user agent, one page at
  a time (no parallel requests).
- Up to 3 retries per page with increasing back-off.
- If a captcha / block page is detected, the scraper logs an error and stops.
  If fewer than `--min-rows` rows were collected, it raises an error, so the
  run is marked as failed.

## 3. Project structure

Target layout; files owned by B and C are added in their branches.

```
kolesa-cars-pipeline/
├── README.md
├── requirements.txt
├── airflow_dag.py            # C: Aigerim
├── sql/
│   └── schema.sql            # C: Aigerim (table creation script)
├── src/
│   ├── __init__.py
│   ├── config.py             # C: Aigerim (shared paths/constants)
│   ├── scraper.py            # A: Saniya
│   ├── cleaner.py            # B: Aray
│   └── loader.py             # C: Aigerim
├── data/
│   ├── raw/                  # scraper output (CSV, gitignored)
│   ├── processed/            # cleaner output (CSV, gitignored)
│   └── output.db             # SQLite3 database
├── logs/                     # pipeline logs + saved Airflow run proof
├── tests/
│   ├── fixtures/
│   │   └── cars_page.html    # trimmed real results page for offline tests
│   ├── test_scraper.py       # A: Saniya
│   ├── test_cleaner.py       # B: Aray
│   ├── test_loader.py        # C: Aigerim
│   └── test_dag.py           # C: Aigerim (skipped without Airflow)
└── docs/
    └── screenshots/          # Airflow UI, task logs, DB queries
```

## 4. Tech stack

| Purpose | Tool |
|---|---|
| Language | Python 3.10+ (developed on 3.12) |
| Browser automation | Playwright (headless Chromium) |
| HTML parsing | BeautifulSoup4 |
| Data cleaning | pandas — *TODO (B: Aray)* |
| Storage | SQLite3 (`sqlite3` from the standard library) |
| Orchestration | Apache Airflow 3 (TaskFlow API; the DAG also works on Airflow 2) |
| Tests | pytest |

## 5. Setup

```bash
git clone <repo-url>
cd kolesa-cars-pipeline

python3 -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate

pip install -r requirements.txt
python -m playwright install chromium
```

## 6. How to run scraping

From the repository root:

```bash
python -m src.scraper --max-pages 40 --log-file logs/scraper.log
```

| Option | Default | Meaning |
|---|---|---|
| `--max-pages` | `40` | how many result pages to open (20 cards each) |
| `--min-rows` | `200` | fail the run if fewer unique rows were collected |
| `--out` | `data/raw/` | output directory (a timestamped file is created) or an explicit `.csv` path |
| `--log-file` | none | also write logs to this file (logs always go to the console) |

**Output:** `data/raw/listings_<YYYYMMDD_HHMMSS>.csv` (UTF-8).

**How many rows to expect:** because of repeated listings (see section 2),
each page gives about 12–20 new rows. A 40-page run produced **535 unique rows**
in about 4–5 minutes.

**Exit code:** `0` on success. A page that keeps failing after 3 retries is
skipped, and a captcha stops the run early. If the run ends with fewer than
`--min-rows` unique rows, or the browser cannot start, an exception is raised
and the exit code is non-zero. When too few rows were collected, the partial
CSV is still saved for debugging.

From Python (e.g. inside an Airflow task):

```python
from src.scraper import run_scraper

csv_path = run_scraper(max_pages=40, out_path="data/raw", min_rows=200)
```

## 7. Raw data columns

All values are strings, kept as shown on the site (only extra whitespace is
collapsed). Nothing is cleaned at this stage.

| Column | Example | Note |
|---|---|---|
| `listing_id` | `234249412` | from `data-id`; unique within a file |
| `url` | `https://kolesa.kz/a/show/234249412` | absolute, without query string |
| `title` | `Kia Rio` | brand + model (+ trim); **no year** |
| `price_raw` | `4 700 000 ₸` | spaces and currency sign |
| `city` | `Алматы` | |
| `description_raw` | `2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, с пробегом 163 000 км, …` | year, condition, body, engine, fuel, gearbox, mileage, extras; often cut with `...`; sometimes starts with `На заказ,` |
| `date_raw` | `30 ноября` | date the listing was last bumped up, not the posting date (see section 8) |
| `views_raw` | `21` | view counter, filled in by JavaScript |
| `scraped_at` | `2026-11-30T10:35:06` | ISO timestamp of the page scrape |

## 8. Data notes for cleaning (B: Aray)

Facts found while auditing a 40-page run (535 unique rows):

- **`date_raw` is the same for every row** (`30 ноября` in all 535 rows). The
  date on a card is the date the listing was last bumped up in search, not the
  original posting date, so `posted_date` cannot be derived from it.
- **Descriptions are truncated:** 256 of 535 `description_raw` values end with
  `...`, so the last parameters or free text may be missing.
- **The year is not always first:** 33 descriptions start with `На заказ,`
  (made to order), e.g. `На заказ, 2026 г., новый седан, ...`. Search for the
  `<YYYY> г.` pattern instead of reading the first token.
- **Mileage is not always present.** It is missing for most new cars (157 of 182
  rows with `новый`) and for some used cars (about 41 of 353). When present it
  appears either as `с пробегом 130 000 км` or as a bare `2 км`.
- **`title` contains brand, model and sometimes the trim**, e.g.
  `Haval Jolion Premium 1.5T DCT (2WD)`; it never contains the year (the year
  is in `description_raw`).
- **Some pages give 0 new rows — this is expected.** The site reshuffles the
  default listing order on every request, so pages can repeat listings already
  collected. The scraper de-duplicates by `listing_id` (all IDs in the raw CSV
  are unique) and simply continues.

## 9. Data cleaning

> **TODO (B: Aray):** cleaning steps (duplicates, missing values, text
> normalization, type conversion, validation), row counts before/after each
> step, how to run `src/cleaner.py`.

## 10. Database schema

The table creation script is [`sql/schema.sql`](sql/schema.sql). The loader
applies it automatically (every statement uses `IF NOT EXISTS`), or by hand:

```bash
python -m src.loader --init-db          # or: sqlite3 data/output.db < sql/schema.sql
```

**Table `car_listings`** — one row per listing, primary key `listing_id`:

| Column | Type | Rule |
|---|---|---|
| `listing_id` | TEXT **PRIMARY KEY** | Kolesa.kz ad id |
| `url` | TEXT NOT NULL | |
| `brand`, `model` | TEXT NOT NULL | |
| `year` | INTEGER | `CHECK 1960..2100` |
| `price_kzt` | INTEGER NOT NULL | `CHECK > 0` |
| `city` | TEXT | |
| `mileage_km` | INTEGER | `CHECK >= 0`; NULL for most new cars |
| `engine_volume_l` | REAL | `CHECK > 0`; NULL for electric cars |
| `fuel_type`, `transmission`, `body_type` | TEXT | English categories from the cleaner |
| `posted_date` | TEXT | always NULL: the site shows only the "bump" date (section 8) |
| `scraped_at` | TEXT NOT NULL | ISO datetime |
| `condition` | TEXT | `CHECK IN ('new', 'used')` |
| `views` | INTEGER | `CHECK >= 0` |
| `first_loaded_at`, `last_loaded_at` | TEXT NOT NULL | set by the loader |

Indexes: `brand`, `city`, `price_kzt`.

**Table `pipeline_runs`** — one row per pipeline execution (proof of the run):
`run_id` (PK, the Airflow run id), `started_at`, `finished_at`,
`rows_scraped`, `rows_after_cleaning`, `rows_loaded`, `rows_inserted`,
`rows_updated`, `rows_rejected`, `status` (`running` / `success` / `failed`),
`message` (error text of a failed run).

**How loading works** (`src/loader.py`):
1. Creates `data/output.db` and the tables if they do not exist.
2. Reads the clean CSV, converts every value to its SQL type (empty → NULL) and
   validates it (required fields, ranges, categories). Invalid rows are skipped,
   logged and counted in `rows_rejected`.
3. Writes all rows in **one transaction** with an UPSERT:
   `INSERT ... ON CONFLICT(listing_id) DO UPDATE`. A listing that already exists
   is updated (new price, views), not duplicated, so the daily run is
   **idempotent**: running it twice gives the same row count.
4. Adds a row to `pipeline_runs`.

```bash
python -m src.loader                                   # data/processed/listings_clean.csv -> data/output.db
python -m src.loader --in-path <clean.csv> --db-path <file.db>
python -m src.loader --report                          # row counts + example queries
```

Example queries:

```sql
SELECT COUNT(*) FROM car_listings;
SELECT * FROM car_listings LIMIT 10;
SELECT brand, COUNT(*) AS n, CAST(AVG(price_kzt) AS INTEGER) AS avg_price
FROM car_listings GROUP BY brand ORDER BY n DESC LIMIT 10;
SELECT condition, COUNT(*), CAST(AVG(price_kzt) AS INTEGER) FROM car_listings GROUP BY condition;
SELECT * FROM pipeline_runs ORDER BY finished_at DESC;
```

## 11. How to run Airflow

**DAG:** `airflow_dag.py`, `dag_id = kolesa_cars_pipeline`

```
scrape  >>  clean  >>  load  >>  validate
```

| Setting | Value | Why |
|---|---|---|
| `schedule` | `@daily` | runs once per 24 h (never more often) |
| `catchup` | `False` | no back-filling of missed days |
| `max_active_runs` | `1` | two runs never write the DB at the same time |
| `retries` / `retry_delay` | `2` / `5 min` | the site can be slow or reshuffle pages |
| `execution_timeout` | scrape 30 min, clean/load 10 min | a hanging browser does not block the DAG |
| `on_failure_callback` | writes `status='failed'` to `pipeline_runs` | failed runs are visible in the DB too |

Tasks pass file paths through XCom: `scrape` returns the raw CSV path and row
count, `clean` returns the clean CSV path, `load` returns the number of loaded
rows, and `validate` fails the run if fewer than 200 rows were loaded or the
`pipeline_runs` row is missing. `validate` also writes `logs/db_snapshot.txt`.
All tasks log with `logging`; the same lines are appended to `logs/pipeline.log`.

**Install (Linux, macOS or WSL2).** Airflow does not run natively on Windows;
on Windows use WSL2 (`wsl --install -d Ubuntu` in an admin PowerShell, then
reboot). Clone the repo **inside the Linux home folder** (not under `/mnt/c`):

```bash
sudo apt update && sudo apt install -y python3-venv python3-pip git
git clone https://github.com/SSSSSansan/kolesa-cars-pipeline.git ~/kolesa-cars-pipeline
cd ~/kolesa-cars-pipeline

python3 -m venv .venv-airflow
source .venv-airflow/bin/activate

AIRFLOW_VERSION=3.4.0
PYTHON_VERSION="$(python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')"
pip install "apache-airflow==${AIRFLOW_VERSION}" \
  --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"
pip install -r requirements.txt
python -m playwright install --with-deps chromium     # browser + Linux libraries for headless mode
```

**Register the DAG and start Airflow:**

```bash
export AIRFLOW_HOME=~/airflow
mkdir -p "$AIRFLOW_HOME/dags"
ln -sf "$PWD/airflow_dag.py" "$AIRFLOW_HOME/dags/kolesa_dag.py"   # symlink: the DAG finds the repo by itself
airflow standalone
```

`airflow standalone` creates the metadata DB, starts the scheduler and the web
UI on <http://localhost:8080> and prints the `admin` password (it is also saved
in `$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated`).

**Run the DAG:**
1. Open the UI, find `kolesa_cars_pipeline`, switch it **on** (unpause).
2. Press **Trigger** (or in a second terminal: `airflow dags trigger kolesa_cars_pipeline`).
3. Wait ~5–6 minutes until all four tasks are green.

Quick check without the scheduler (one process, logs in the terminal):
`airflow dags test kolesa_cars_pipeline`.

**Where the logs are:**
- Airflow UI → DAG → run → task → *Logs*;
- on disk: `$AIRFLOW_HOME/logs/dag_id=kolesa_cars_pipeline/run_id=<run>/task_id=<task>/attempt=<n>.log`;
- in the repo: `logs/pipeline.log` (all steps) and `logs/db_snapshot.txt`.

**Saving the proof** (committed to the repo): copy the four task logs of the
green run into `logs/airflow_run/`, and put screenshots of the green run (Grid
view), of each task log and of a SQL query on `data/output.db` into
`docs/screenshots/`.

```bash
RUN_DIR=$(ls -d "$AIRFLOW_HOME"/logs/dag_id=kolesa_cars_pipeline/run_id=* | tail -1)
mkdir -p logs/airflow_run
for t in scrape clean load validate; do cp "$RUN_DIR/task_id=$t/"attempt=*.log "logs/airflow_run/$t.log"; done
```

## 12. Expected output

**Raw CSV** (`data/raw/listings_<timestamp>.csv`, first rows):

```csv
listing_id,url,title,price_raw,city,description_raw,date_raw,views_raw,scraped_at
234249412,https://kolesa.kz/a/show/234249412,Kia Rio,4 700 000 ₸,Алматы,"2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, с пробегом 163 000 км, белый, металлик, Машина в хорошем состоянии Все...",30 ноября,0,2026-11-30T10:35:06
234249096,https://kolesa.kz/a/show/234249096,Chevrolet Niva,1 650 000 ₸,Уральск,"2014 г., Б/у внедорожник, 1.7 л, бензин, КПП механика, с пробегом 120 000 км, Машина на ходу, пооный привод всё работа...",30 ноября,0,2026-11-30T10:35:06
224269740,https://kolesa.kz/a/show/224269740,Haval M6 Comfort 1.5T MT,7 590 000 ₸,Костанай,"2026 г., новый кроссовер, 1.5 л, бензин, КПП механика, дневные ходовые огни, велюр, аудиосистема, bluetooth, климат-ко...",30 ноября,21,2026-11-30T10:35:06
```

**Scraper log of a successful run** (short 2-page run; paths shortened):

```text
2026-11-30 10:42:23,440 INFO __main__: Starting scraper: max_pages=2, min_rows=10, output=<repo>/data/raw/listings_20261130_104223.csv
2026-11-30 10:42:34,557 INFO __main__: Page 1: 20 cards, 20 new, total 20
2026-11-30 10:42:41,541 INFO __main__: Page 2: 20 cards, 9 new, total 29
2026-11-30 10:42:41,573 INFO __main__: Scraped 29 rows -> <repo>/data/raw/listings_20261130_104223.csv
2026-11-30 10:42:41,574 INFO __main__: Scraper finished OK: 29 rows, 2 pages, 0 pages with 0 new rows, stop reason: max_pages reached
```

The last line `Scraper finished OK: …` is the proof that the scraping stage
completed. A failed run ends with an error instead, for example:

```text
RuntimeError: Scraper FAILED: 20 rows < min_rows=1000 (pages ok: 1, stop reason: max_pages reached)
```

**Database** `data/output.db` after one run (output of `python -m src.loader --report`):

```text
-- Rows in car_listings
535

-- Top 10 brands (brand | n | avg_price_kzt)
Toyota | 67 | 19490689
Hyundai | 54 | 10856122
Kia | 44 | 9647027
Zeekr | 27 | 51537037
Chevrolet | 26 | 9546153
...
```

A second run on the same data gives `0 inserted, 535 updated` and the table
still has 535 rows (idempotent load).

**Pipeline log of a successful DAG run** (`logs/pipeline.log`, shortened):

```text
INFO kolesa_pipeline: === STEP 1/4 scrape: https://kolesa.kz/cars/, max_pages=40 ===
INFO src.scraper: Scraper finished OK: 535 rows, 40 pages, ...
INFO kolesa_pipeline: Scraped 535 rows -> <repo>/data/raw/listings_<timestamp>.csv
INFO kolesa_pipeline: === STEP 2/4 clean: <repo>/data/raw/listings_<timestamp>.csv ===
INFO src.cleaner: Cleaned: 535 -> 535 rows
INFO kolesa_pipeline: === STEP 3/4 load: <repo>/data/processed/listings_clean.csv -> <repo>/data/output.db ===
INFO src.loader: Loaded 535 rows into car_listings (535 inserted, 0 updated, 0 rejected); table now has 535 rows
INFO kolesa_pipeline: === STEP 4/4 validate ===
INFO kolesa_pipeline: Pipeline finished OK: run_id=manual__..., scraped=535, cleaned=535, loaded=535, table total=535
```

The last line `Pipeline finished OK` appears only if all four steps succeeded.

## 13. Tests

```bash
python -m pytest tests/ -q
```

The scraper tests run offline: parsing is checked on a saved, trimmed copy of a
real results page (`tests/fixtures/cars_page.html`), and `run_scraper` is
checked with a fake browser (success, too few rows, captcha).

The loader tests use a temporary database: schema and indexes are created,
loading twice gives the same row count, changed prices are updated, invalid
rows are rejected, and a `pipeline_runs` row is written. `tests/test_dag.py`
checks the DAG structure (tasks, order, `@daily`, retries); it is skipped where
Airflow is not installed.

## 14. Team and roles

| Letter | Name | Responsibility | Files |
|---|---|---|---|
| A | Saniya | Scraping: website research, Playwright scraper, raw data | `src/scraper.py`, `tests/test_scraper.py`, `tests/fixtures/cars_page.html`, `data/raw/` |
| B | Aray | Cleaning: duplicates, missing values, normalization, type conversion | `src/cleaner.py`, `tests/test_cleaner.py`, `data/processed/` |
| C | Aigerim | Database and Airflow: schema, loader, DAG, run proof | `sql/schema.sql`, `src/config.py`, `src/loader.py`, `airflow_dag.py`, `tests/test_loader.py`, `data/output.db`, `logs/`, `docs/screenshots/` |
