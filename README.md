# Kolesa.kz Cars — Data Pipeline

## Table of contents

1. [Project overview](#1-project-overview)
2. [Website description](#2-website-description)
3. [Project structure](#3-project-structure)
4. [Tech stack](#4-tech-stack)
5. [Setup](#5-setup)
6. [How to run scraping](#6-how-to-run-scraping)
7. [Raw data columns](#7-raw-data-columns)
8. [Data notes for cleaning (B: Aray)](#8-data-notes-for-cleaning-b-aray)
9. [Data cleaning](#9-data-cleaning)
10. [Database schema](#10-database-schema)
11. [How to run Airflow](#11-how-to-run-airflow)
12. [Expected output](#12-expected-output)
13. [Tests](#13-tests)
14. [Team and roles](#14-team-and-roles)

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

```
kolesa-cars-pipeline/
├── README.md
├── requirements.txt
├── airflow_dag.py              # C: Aigerim — Airflow DAG kolesa_cars_pipeline
├── sql/
│   └── schema.sql              # C: Aigerim — table creation script
├── src/
│   ├── __init__.py
│   ├── config.py               # C: Aigerim — shared paths and constants
│   ├── scraper.py              # A: Saniya
│   ├── cleaner.py              # B: Aray
│   └── loader.py               # C: Aigerim
├── data/
│   ├── raw/                    # scraper output (CSV, gitignored)
│   ├── processed/              # cleaner output (CSV + cleaning report, gitignored)
│   └── output.db               # SQLite3 database (committed)
├── logs/
│   ├── pipeline.log            # all pipeline steps of the Airflow runs
│   ├── db_snapshot.txt         # DB snapshot written by the validate task
│   ├── db_query.txt            # output of the SQL queries in screenshot 07
│   └── airflow_run/            # task logs of one green Airflow run
│       ├── scrape.log
│       ├── clean.log
│       ├── load.log
│       └── validate.log
├── tests/
│   ├── fixtures/
│   │   └── cars_page.html      # trimmed real results page for offline tests
│   ├── test_scraper.py         # A: Saniya
│   ├── test_cleaner.py         # B: Aray
│   ├── test_loader.py          # C: Aigerim
│   └── test_dag.py             # C: Aigerim (needs Airflow)
└── docs/
    └── screenshots/            # Airflow UI and DB query screenshots (00–07)
```

## 4. Tech stack

| Purpose | Tool |
|---|---|
| Language | Python 3.10+ (developed on 3.12) |
| Browser automation | Playwright (headless Chromium) |
| HTML parsing | BeautifulSoup4 |
| Data cleaning | pandas (string parsing, de-duplication, nullable integer types) |
| Storage | SQLite3 (`sqlite3` from the standard library) |
| Orchestration | Apache Airflow 3 (TaskFlow API; the DAG also works on Airflow 2) |
| Tests | pytest |

## 5. Setup

```bash
git clone https://github.com/SSSSSansan/kolesa-cars-pipeline.git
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
each page gives about 12–20 new rows. 40-page runs produced 535, 641, 559 and
616 unique rows; one run takes about 4–5 minutes.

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

`src/cleaner.py` (pandas) turns the raw CSV into `data/processed/listings_clean.csv`
and writes a per-step report next to it (`listings_clean_report.md`).

**How to run:**

```bash
python -m src.cleaner                                  # newest data/raw/listings_*.csv -> data/processed/listings_clean.csv
python -m src.cleaner --in-path <raw.csv> --out-path <clean.csv>
```

From Python: `run_cleaner(in_path, out_path) -> str` (returns the output path).

**Steps** (in the order they run):

| # | Step | What it does |
|---|---|---|
| 0 | Read + check | Reads every column as a string; raises `ValueError` if a raw column is missing |
| 1 | Text normalization | Every raw value: Unicode NFKC, non-breaking spaces → spaces, whitespace collapsed, trimmed |
| 2 | Duplicates by key | Drops rows with an empty `listing_id`, then duplicate `listing_id` (keeps the first) |
| 3 | Parsing and type conversion | See the table below |
| 4 | Missing values | Drops rows without `price_kzt`, `brand`, `model` or `scraped_at`, and rows with an empty `url`; optional fields stay NULL |
| 5 | Range validation | Drops rows with `price_kzt < 100 000`; out-of-range year, engine volume and mileage become NULL (see below) |
| 6 | Near-duplicates | Drops repeated `url`, then rows with the same `title` + `price_kzt` + `city` + `description_raw` |
| 7 | Final types | `year`, `price_kzt`, `mileage_km`, `views` → nullable integer (`Int64`); `engine_volume_l` → float |
| 8 | Minimum size | Raises `ValueError` if fewer than 200 rows remain |

**Parsing rules:**

| Clean column | Source | Rule |
|---|---|---|
| `price_kzt` | `price_raw` | digits only (`4 700 000 ₸` → `4700000`); empty or 0 → NULL |
| `brand`, `model` | `title` | brand from a list of known brands, longest match first (`Land Rover`, `Mercedes-Benz`, `ВАЗ (Lada)` → `Lada`); unknown brand → first word; the rest is the model |
| `city` | `city` | spelling aliases unified (`Алма-Ата` → `Алматы`, `Нур-Султан` → `Астана`, Latin spellings → Cyrillic) |
| `year` | `description_raw` | `<YYYY> г.` in the first two tokens only; must be 1960 … (latest scrape year + 1), else NULL |
| `condition`, `body_type` | `description_raw` | `новый` / `Б/у` → `new` / `used`; body → English (`седан` → `sedan`, `внедорожник` → `suv`, … 13 types) |
| `engine_volume_l` | `description_raw` | `1.6 л` → `1.6`; must be 0.2 … 10 L, else NULL |
| `fuel_type` | `description_raw` | `бензин` → `petrol`, `дизель` → `diesel`, `газ`, `газ-бензин`, `гибрид`, `электричество` → `gas`, `petrol_gas`, `hybrid`, `electric` |
| `transmission` | `description_raw` | `КПП автомат / механика / вариатор / робот` → `automatic` / `manual` / `cvt` / `robot` |
| `mileage_km` | `description_raw` | `с пробегом 163 000 км` or `2 км` → integer; above 1 500 000 km → NULL |
| `views` | `views_raw` | digits only (`400+` → `400`) |
| `scraped_at` | `scraped_at` | ISO datetime `YYYY-MM-DDTHH:MM:SS` |
| `posted_date` | — | always NULL (see section 8) |

Description tokens are recognised by their shape, not by position, so missing
parts (no engine for electric cars, no mileage for new cars) do not shift the
other fields. When a description ends with `...`, its last (cut) token is ignored.

**Clean columns (16):** `listing_id`, `url`, `brand`, `model`, `year`,
`price_kzt`, `city`, `mileage_km`, `engine_volume_l`, `fuel_type`,
`transmission`, `body_type`, `posted_date`, `scraped_at`, `condition`, `views`.

**Result of the latest Airflow run** (`logs/airflow_run/clean.log`):

| Step | Rows after step |
|---|---|
| loaded | 616 |
| drop empty listing_id | 616 |
| drop duplicate listing_id | 616 |
| drop missing price/brand/model/scraped_at | 616 |
| drop empty url | 616 |
| drop price < 100000 | 616 |
| drop near-duplicates | 616 |

`Cleaned: 616 -> 616 rows`. No rows were removed because the scraper already
de-duplicates by `listing_id` and the raw data had no empty values. NULL counts
in the clean data: `year` 1, `mileage_km` 181, `engine_volume_l` 8,
`posted_date` 616.

**Known limitations:**
- Placeholder mileages below the 1 500 000 km limit are kept: `data/output.db`
  contains 2 listings with `999999` km and 1 with `900000` km.
- There is no upper price limit; only prices below 100 000 KZT are dropped.
- An unknown brand falls back to the first word of the title.
- `posted_date` is always NULL (the site shows only the bump date).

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

On macOS skip the `apt` line and use `python -m playwright install chromium`.
The project was run with Airflow 3.4.0 on Python 3.12.

**Register the DAG and start Airflow:**

```bash
export AIRFLOW_HOME=~/airflow
mkdir -p "$AIRFLOW_HOME/dags"
ln -sf "$PWD/airflow_dag.py" "$AIRFLOW_HOME/dags/kolesa_dag.py"   # symlink: the DAG finds the repo by itself
airflow standalone
```

`airflow standalone` creates the metadata DB, starts the scheduler and the web
UI on <http://localhost:8080> and prints the `admin` password (it is also saved
in `$AIRFLOW_HOME/simple_auth_manager_passwords.json.generated`; never commit
this file).

**Hide the Airflow example DAGs (optional).** After the first start, set
`load_examples = False` in `$AIRFLOW_HOME/airflow.cfg` (section `[core]`) and
restart, otherwise the UI lists about 100 example DAGs. On a fresh setup you can
also reset the metadata DB with `airflow db reset -y` to remove already loaded
examples.

**Run the DAG:**
1. Open the UI, find `kolesa_cars_pipeline`, switch it **on** (unpause).
2. Press **Trigger** (or in a second terminal: `airflow dags trigger kolesa_cars_pipeline`).
3. Wait ~5–6 minutes per run until all four tasks are green.

Note: when the DAG is unpaused, Airflow immediately creates the scheduled run
for the latest `@daily` interval (`scheduled__<date>`). Together with a manual
trigger this gives **two runs in a row**; because of `max_active_runs=1` the
manual run waits in the queue until the scheduled one finishes (about 10 minutes
in total).

Quick check without the scheduler (one process, logs in the terminal):
`airflow dags test kolesa_cars_pipeline`.

**Where the logs are:**
- Airflow UI → DAG → run → task → *Logs*;
- on disk: `$AIRFLOW_HOME/logs/dag_id=kolesa_cars_pipeline/run_id=<run>/task_id=<task>/attempt=<n>.log`;
- in the repo: `logs/pipeline.log` (all steps) and `logs/db_snapshot.txt`.

**Saving the proof** (committed to the repo): copy the four task logs of the
green run into `logs/airflow_run/`, and put screenshots of the green run, of
the task logs and of a SQL query on `data/output.db` into `docs/screenshots/`.
`ls -dt` picks the newest run by time (a plain `ls | tail -1` would sort
`scheduled__…` after `manual__…` alphabetically):

```bash
RUN_DIR=$(ls -dt "$AIRFLOW_HOME"/logs/dag_id=kolesa_cars_pipeline/run_id=* | head -1)
mkdir -p logs/airflow_run
for t in scrape clean load validate; do cp "$RUN_DIR/task_id=$t/"attempt=*.log "logs/airflow_run/$t.log"; done
```

The task logs contain absolute paths of the machine; replace them (for example
with `<repo>`) before committing.

## 12. Expected output

**Raw CSV** (`data/raw/listings_<timestamp>.csv`, first rows):

```csv
listing_id,url,title,price_raw,city,description_raw,date_raw,views_raw,scraped_at
234249412,https://kolesa.kz/a/show/234249412,Kia Rio,4 700 000 ₸,Алматы,"2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, с пробегом 163 000 км, белый, металлик, Машина в хорошем состоянии Все...",30 ноября,0,2026-11-30T10:35:06
234249096,https://kolesa.kz/a/show/234249096,Chevrolet Niva,1 650 000 ₸,Уральск,"2014 г., Б/у внедорожник, 1.7 л, бензин, КПП механика, с пробегом 120 000 км, Машина на ходу, пооный привод всё работа...",30 ноября,0,2026-11-30T10:35:06
224269740,https://kolesa.kz/a/show/224269740,Haval M6 Comfort 1.5T MT,7 590 000 ₸,Костанай,"2026 г., новый кроссовер, 1.5 л, бензин, КПП механика, дневные ходовые огни, велюр, аудиосистема, bluetooth, климат-ко...",30 ноября,21,2026-11-30T10:35:06
```

**Key log lines of the latest successful Airflow run**
(`manual__2026-11-30T14:31:10.796209+00:00`, from `logs/airflow_run/*.log`):

```text
=== STEP 1/4 scrape: https://kolesa.kz/cars/, max_pages=40 ===
Scraper finished OK: 616 rows, 40 pages, 2 pages with 0 new rows, stop reason: max_pages reached
=== STEP 2/4 clean: <repo>/data/raw/listings_20261130_193556.csv ===
Cleaned: 616 -> 616 rows
=== STEP 3/4 load: <repo>/data/processed/listings_clean.csv -> <repo>/data/output.db ===
Loaded 616 rows into car_listings (303 inserted, 313 updated, 0 rejected); table now has 1237 rows
=== STEP 4/4 validate ===
Rows loaded in this run: 616; rows in car_listings: 1237
Pipeline finished OK: run_id=manual__2026-11-30T14:31:10.796209+00:00, scraped=616, cleaned=616, loaded=616, table total=1237
```

The line `Pipeline finished OK` appears only if all four steps succeeded.
`313 updated` shows the idempotent UPSERT: listings already loaded by an
earlier run were updated, not duplicated.

**Database** `data/output.db` after three successful runs
(`logs/db_snapshot.txt`, written by the `validate` task):

```text
-- Rows in car_listings
1237

-- Last 5 pipeline runs
run_id | status | rows_scraped | rows_after_cleaning | rows_loaded | rows_inserted | rows_updated
manual__2026-11-30T14:31:10.796209+00:00 | success | 616 | 616 | 616 | 303 | 313
scheduled__2026-11-30T00:00:00+00:00     | success | 559 | 559 | 559 | 293 | 266
manual__2026-11-30T14:26:26.293061+00:00 | success | 641 | 641 | 641 | 641 | 0

-- Top 10 brands (brand | n | avg_price_kzt)
Toyota | 218 | 13790949
Hyundai | 111 | 10457279
Mercedes-Benz | 87 | 16756420
Kia | 76 | 10704342
Lada | 72 | 2775277
...
```

**Scraper log of a short standalone run** (`--max-pages 2 --min-rows 10`):

```text
2026-11-30 10:42:23,440 INFO __main__: Starting scraper: max_pages=2, min_rows=10, output=<repo>/data/raw/listings_20261130_104223.csv
2026-11-30 10:42:34,557 INFO __main__: Page 1: 20 cards, 20 new, total 20
2026-11-30 10:42:41,541 INFO __main__: Page 2: 20 cards, 9 new, total 29
2026-11-30 10:42:41,573 INFO __main__: Scraped 29 rows -> <repo>/data/raw/listings_20261130_104223.csv
2026-11-30 10:42:41,574 INFO __main__: Scraper finished OK: 29 rows, 2 pages, 0 pages with 0 new rows, stop reason: max_pages reached
```

A failed scraper run ends with an error instead, for example:

```text
RuntimeError: Scraper FAILED: 20 rows < min_rows=1000 (pages ok: 1, stop reason: max_pages reached)
```

### Proof of a successful Airflow run

Three runs of `kolesa_cars_pipeline` finished with all four tasks green: the
`airflow dags test` run, the scheduled run and a manual run. Task logs of the
manual run `manual__2026-11-30T14:31:10.796209+00:00`:
[`scrape.log`](logs/airflow_run/scrape.log),
[`clean.log`](logs/airflow_run/clean.log),
[`load.log`](logs/airflow_run/load.log),
[`validate.log`](logs/airflow_run/validate.log);
all steps of all runs: [`logs/pipeline.log`](logs/pipeline.log);
database snapshot: [`logs/db_snapshot.txt`](logs/db_snapshot.txt);
SQL query output: [`logs/db_query.txt`](logs/db_query.txt).

**Dashboard:** 3 successful runs, 0 failed, all components healthy.

![Airflow dashboard](docs/screenshots/00_dashboard.png)

**DAG grid:** 3 runs × 4 tasks, all green; schedule `0 0 * * *` (`@daily`), owner `kolesa-team`.

![DAG grid](docs/screenshots/01_dag_grid_success.png)

**DAG graph:** `scrape → clean → load → validate`.

![DAG graph](docs/screenshots/02_dag_graph.png)

**DAG code:** `retries`, `retry_delay`, `schedule="@daily"`, `catchup=False`.

![DAG code](docs/screenshots/03_dag_code.png)

**Runs list:** 3 successful runs (the "triggered by" column is blurred).

![Runs list](docs/screenshots/04_runs_list.png)

**scrape task log:** `Scraper finished OK: 616 rows, 40 pages …`.

![scrape log](docs/screenshots/05_log_scrape.png)

**validate task log:** `Pipeline finished OK: … table total=1237`.

![validate log](docs/screenshots/06_log_validate.png)

**SQL query output** on `data/output.db` (rendered from `logs/db_query.txt`).

![DB query](docs/screenshots/07_db_query.png)

## 13. Tests

```bash
python -m pytest tests/ -q
```

Current result without Airflow installed: **67 passed, 1 skipped**
(12 scraper tests, 39 cleaner tests, 16 loader tests; `tests/test_dag.py` is
skipped because it needs Airflow).

- **Scraper:** parsing is checked offline on a saved, trimmed copy of a real
  results page (`tests/fixtures/cars_page.html`); `run_scraper` is checked with
  a fake browser (success, too few rows, captcha).
- **Cleaner:** parametrized tests for every parser (price, title, description,
  views, city, text normalization), dropping bad and duplicate rows, missing
  columns, too few rows and an end-to-end `run_cleaner` on a temporary file.
- **Loader:** uses a temporary database: schema and indexes are created,
  loading twice gives the same row count, changed prices are updated, invalid
  rows are rejected, and a `pipeline_runs` row is written.
- **DAG:** `tests/test_dag.py` checks the tasks, their order, `@daily`,
  `catchup=False` and retries. Run it inside the Airflow environment:
  `.venv-airflow/bin/python -m pytest tests/test_dag.py -q`.

## 14. Team and roles

| Letter | Name | Responsibility | Files |
|---|---|---|---|
| A | Saniya | Scraping: website research, Playwright scraper, raw data, Airflow run proof (task logs, screenshots) | `src/scraper.py`, `tests/test_scraper.py`, `tests/fixtures/cars_page.html`, `data/raw/`, `logs/airflow_run/`, `docs/screenshots/` |
| B | Aray | Cleaning: duplicates, missing values, text normalization, type conversion, validation | `src/cleaner.py`, `tests/test_cleaner.py`, `data/processed/` |
| C | Aigerim | Database and Airflow: schema, loader, DAG, configuration | `sql/schema.sql`, `src/config.py`, `src/loader.py`, `airflow_dag.py`, `tests/test_loader.py`, `tests/test_dag.py`, `data/output.db` |
