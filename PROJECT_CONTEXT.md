# PROJECT_CONTEXT.md — Kolesa.kz Data Pipeline (Final Project)

> **Purpose of this file:** context for an LLM assistant (Claude / ChatGPT / Cursor / etc.).
> Every teammate pastes this whole file at the start of a chat and adds one line: **"I am Role A"** (or B / C).
> The LLM then helps only with that role's scope and respects the interfaces below.

---

## 1. Project in one paragraph

Build a complete mini data pipeline **"from website to database"** for **Kolesa.kz — Cars** (`https://kolesa.kz/cars/`, a Kazakhstan car-classifieds site, JavaScript-rendered listings):

```
Kolesa.kz  --(Selenium/Playwright)-->  raw data  --(pandas cleaning)-->  clean data  --(sqlite3)-->  data/output.db
                         \_______________ orchestrated by Apache Airflow DAG (daily) _______________/
```

Team: **3 people**. Language of code, comments, docstrings, README: **English**.

---

## 2. Assignment requirements (source of truth — do not violate)

**Objective:** scraping → cleaning → SQLite3 table → Airflow automation.

1. **Website:** dynamic (JS-rendered). Each group must have a *different* website (duplicates = 0 points). Site must not be one used in practical sessions.
2. **Collection:** use **Selenium or Playwright**; proper handling of dynamic content (waits, scrolling/pagination); extract meaningful structured data; **minimum 200 records after cleaning**.
3. **Cleaning:** remove duplicates, handle missing values, normalize text fields, type conversions (more is allowed).
4. **Storage:** create a **SQLite3** database file, a **clear table schema**, insert the cleaned dataset.
5. **Airflow:** DAG runs **no more than once per 24 hours**; must include **scraping → cleaning → loading**; **logging and retries**; **at least one successful run**; **logs must clearly prove** the entire pipeline executed correctly.

**Repository must be public (or instructor has access) and contain:**
- full source code
- Airflow DAG
- table creation script (SQL or Python) showing the SQLite schema
- `README.md` with: website description, how to run scraping, how to run Airflow, expected output

**Defense:** each group presents the project.

---

## 3. Repository structure (target)

```
kolesa-pipeline/
├── README.md                 # Role C assembles; each role writes its own section
├── requirements.txt          # each role appends own deps
├── airflow_dag.py            # Role C  (copied/symlinked into $AIRFLOW_HOME/dags)
├── sql/
│   └── schema.sql            # Role C  (table creation script)
├── src/
│   ├── __init__.py
│   ├── config.py             # shared constants (paths, URLs, column lists) — agreed by all, owned by C
│   ├── scraper.py            # Role A
│   ├── cleaner.py            # Role B
│   └── loader.py             # Role C
├── data/
│   ├── raw/                  # Role A output (gitignored except one small sample)
│   ├── processed/            # Role B output (gitignored except one small sample)
│   └── output.db             # Role C output (SQLite3)
├── logs/                     # pipeline logs + saved Airflow run proof
├── tests/
│   ├── test_scraper.py       # Role A
│   ├── test_cleaner.py       # Role B
│   └── test_loader.py        # Role C
├── docs/
│   └── screenshots/          # Airflow UI green run, task logs, DB query screenshots
└── .gitignore
```

---

## 4. Shared data contract (agree on this FIRST — it lets all 3 work in parallel)

### 4.1 Stage interfaces

| Stage | Module | Public function | Input | Output |
|---|---|---|---|---|
| Scrape | `src/scraper.py` | `run_scraper(max_pages: int, out_path: str) -> str` | site URL, page limit | `data/raw/listings_<YYYYMMDD_HHMMSS>.csv` (returns the path) |
| Clean | `src/cleaner.py` | `run_cleaner(in_path: str, out_path: str) -> str` | raw CSV | `data/processed/listings_clean.csv` (returns the path) |
| Load | `src/loader.py` | `run_loader(in_path: str, db_path: str) -> int` | clean CSV | rows inserted/upserted into `data/output.db` (returns count) |

Each function: no hidden globals, raises a clear exception on failure, logs with the standard `logging` module (never bare `print`). Each module also has an `if __name__ == "__main__":` CLI entry point so it can be run standalone.

### 4.2 RAW columns (Role A produces — all strings, as seen on the site, nothing cleaned)

| Column | Example (illustrative) | Note |
|---|---|---|
| `listing_id` | `"123456789"` | from listing URL / data attribute; used as dedup key |
| `url` | `https://kolesa.kz/a/show/123456789` | absolute URL |
| `title` | `"Toyota Camry 2018"` | brand + model + year as in card title |
| `price_raw` | `"12 500 000 〒"` | raw text with spaces/currency symbol |
| `city` | `"Алматы"` | |
| `description_raw` | `"2018 г., седан, 2.5 л, бензин, пробег 80 000 км"` | short params line shown in the card |
| `date_raw` | `"Сегодня"` / `"12 ноя"` | publication date text, if shown |
| `scraped_at` | `2026-12-01T10:15:00` | ISO timestamp, set by scraper |

Optional (Role A may add if reachable on listing cards or detail pages, then tell B): `transmission_raw`, `body_raw`, `drive_raw`, `color_raw`, `steering_raw`, `customs_raw`, `engine_raw`, `mileage_raw`, `fuel_raw`.

> **Important:** the exact fields and CSS selectors above are *expected*, not verified. Role A must inspect the real DOM first and then update this table (and tell B and C) before others rely on it.

### 4.3 CLEAN / DB columns (Role B produces, Role C stores)

Table **`car_listings`**:

| Column | Type | Rule |
|---|---|---|
| `listing_id` | TEXT **PRIMARY KEY** | unique |
| `url` | TEXT NOT NULL | |
| `brand` | TEXT NOT NULL | normalized (title-case, trimmed, e.g. "Toyota") |
| `model` | TEXT NOT NULL | normalized |
| `year` | INTEGER | 1960 ≤ year ≤ current year + 1, else NULL/dropped |
| `price_kzt` | INTEGER NOT NULL | digits only, > 0 |
| `city` | TEXT | normalized spelling |
| `mileage_km` | INTEGER | NULL for new cars / missing |
| `engine_volume_l` | REAL | e.g. 2.5 |
| `fuel_type` | TEXT | normalized categories (petrol, diesel, gas, hybrid, electric, …) |
| `transmission` | TEXT | normalized categories (automatic, manual, …) |
| `body_type` | TEXT | normalized (sedan, SUV, hatchback, …) |
| `posted_date` | TEXT (ISO date) | parsed from `date_raw` if available, else NULL |
| `scraped_at` | TEXT (ISO datetime) NOT NULL | |

Extra table **`pipeline_runs`** (Role C) — one row per pipeline execution, used as proof in the defense:
`run_id`, `started_at`, `finished_at`, `rows_scraped`, `rows_after_cleaning`, `rows_loaded`, `status`.

Role B decides the exact column list together with A (what is actually scrapable); Role C finalizes `schema.sql` from it. If the columns change, all three update this file.

---

## 5. Roles and split of work (≈ equal load, ~1/3 each)

### ROLE A — Data Collection (Scraping)
**Owns:** `src/scraper.py`, `tests/test_scraper.py`, `data/raw/`, README section *"Website description"* + *"How to run scraping"*.

Tasks:
1. **Reconnaissance:** open Kolesa.kz/cars in the browser, inspect DOM and network tab; decide how listings load (pagination `?page=N` vs infinite scroll / "load more"), find stable selectors; check `robots.txt` and ToS; write findings in README ("Website description").
2. Choose **Playwright (default recommendation: auto-waiting, easy headless install)** or Selenium; record the decision.
3. Implement scraper: headless browser, explicit waits (no blind `sleep` only), scroll/paginate, extract all fields from §4.2, build absolute URLs, `listing_id`, `scraped_at`.
4. Robustness: polite delay between pages (random 1–3 s), realistic user-agent, per-page try/except with retry, stop on empty page, graceful handling of captcha/anti-bot (log + stop, never crash silently), de-dup by `listing_id` during the run.
5. Volume: scrape **≥ 500 raw rows by default** (so ≥ 200 survive cleaning), configurable `max_pages`.
6. Save raw CSV, log counts per page and total.
7. Tests: parsing functions on saved HTML fixtures (so tests work offline).
8. Hand-off: tell B the final raw columns + 3–5 real sample rows ASAP (day 1–2).

**Definition of done:** `python -m src.scraper --max-pages 25` produces a raw CSV with ≥ 500 rows and no crashes; works headless (needed for Airflow).

### ROLE B — Data Cleaning & Preprocessing (+ data quality)
**Owns:** `src/cleaner.py`, `tests/test_cleaner.py`, `notebooks/eda_quality.ipynb` (optional), README section *"Cleaning steps"*.

Tasks:
1. Load raw CSV; document raw data problems found (a short "before" profile: shape, nulls, dtypes, duplicates).
2. **Duplicates:** by `listing_id`, then near-duplicates (same url/title/price/city).
3. **Missing values:** explicit strategy per column (drop vs NULL vs impute) with a reason; rows without `listing_id`/`price`/`brand`/`model` are dropped.
4. **Text normalization:** trim, collapse whitespace, unify case, unify city / fuel / transmission / body-type spellings (RU/EN variants → one canonical value), fix non-breaking spaces.
5. **Parsing & type conversion:** `price_raw` → `price_kzt` int; `title` → `brand`, `model`, `year`; `description_raw` → `mileage_km`, `engine_volume_l`, `fuel_type`, `transmission`, `body_type`; `date_raw` ("Сегодня", "вчера", "12 ноя") → ISO `posted_date`; proper dtypes.
6. **Validation / outliers:** sanity ranges (year, price, mileage), flag/drop impossible rows (e.g. price = 1, mileage 9 999 999); log how many rows each step removed.
7. Write clean CSV; assert **≥ 200 rows** remain (log a warning/raise if fewer).
8. Produce a short **cleaning report** (before/after table) for README and the defense slides.
9. Tests: parametrized unit tests for every parser (price, mileage, engine, date, title).

**Definition of done:** `python -m src.cleaner` turns the raw CSV into a clean CSV whose columns/dtypes exactly match §4.3; per-step row counts are logged.

### ROLE C — Storage & Orchestration (SQLite + Airflow + repo/README integration)
**Owns:** `src/config.py`, `src/loader.py`, `sql/schema.sql`, `airflow_dag.py`, `tests/test_loader.py`, `requirements.txt`, `.gitignore`, final `README.md`, `logs/`, `docs/screenshots/`.

Tasks:
1. **Repo setup (day 1):** create public GitHub repo, folder skeleton, `.gitignore`, `config.py` (paths, URL, DB name), branch/PR rules; invite teammates.
2. **Schema:** write `sql/schema.sql` (`car_listings` + `pipeline_runs`, PK, NOT NULL, CHECK constraints, indexes on `brand`, `city`, `price_kzt`).
3. **Loader:** create DB if missing (apply schema), insert clean rows **idempotently** (`INSERT ... ON CONFLICT(listing_id) DO UPDATE`), so repeated daily runs don't duplicate; write a `pipeline_runs` row; log inserted/updated counts.
4. **Airflow setup:** install Airflow in a clean venv (use `airflow standalone` on macOS/Linux/WSL or Docker); make sure the browser (Chromium via Playwright / Chrome driver) runs headless in that environment.
5. **DAG** `airflow_dag.py`: `dag_id="kolesa_cars_pipeline"`, `schedule="@daily"` (never more often than 24 h), `catchup=False`, `default_args` with `retries=2`, `retry_delay=5 min`; tasks `scrape >> clean >> load` using `PythonOperator`/`@task` and XCom (or file paths) to pass file paths; logging inside each task; a final `validate` task that checks row counts and fails loudly if `< 200`.
6. **Proof of run:** trigger the DAG, get **at least one fully green run**; save Airflow UI screenshot + task logs into `logs/` and `docs/screenshots/`; add a SQL snapshot (`SELECT COUNT(*)`, `SELECT * LIMIT 10`, group-by queries).
7. **README integration:** assemble the final README (website description from A, how to run scraping, **how to run Airflow**, **expected output**, cleaning steps from B, schema, project structure, screenshots).
8. Tests: loader creates schema, is idempotent (run twice → same row count), rejects bad rows.
9. Final check before submission: fresh clone → install → run end to end; repo public.

**Definition of done:** a fresh clone + README instructions reproduce a green Airflow run and a populated `data/output.db`.

---

## 6. Workload balance (sanity check)

| | Role A | Role B | Role C |
|---|---|---|---|
| Hard part | Dynamic scraping, anti-bot, selectors | Many messy-field parsers, RU/EN normalization | Airflow environment + DAG + headless browser in Airflow |
| Medium part | Pagination + retries | Validation + quality report | Loader (idempotent upsert) + schema |
| Light part | Raw tests + README (site) | README (cleaning) | Repo setup + final README + screenshots |
| Share | ~33% | ~33% | ~33% |

Cross-help (so nobody is blocked): B writes the **first version of fixtures/sample data** from A's early output; A reviews B's parsers on real rows; C reviews A's and B's code for headless/Airflow compatibility (no GUI, no absolute local paths, no `input()`).

---

## 7. Suggested order of work (phases)

1. **Phase 0 — Alignment (all, ~1 h):** confirm this file, pick Playwright vs Selenium, repo created (C), agree raw/clean columns (§4).
2. **Phase 1 — Parallel build:**
   - A: scraper + first raw sample → shared with B and C quickly.
   - B: cleaner against A's sample (or a hand-made fake CSV until real data exists).
   - C: schema + loader + Airflow installed with a dummy DAG (hello-world tasks) so the environment risk is solved early.
3. **Phase 2 — Integration:** real `scrape >> clean >> load` DAG, fix mismatches between stages.
4. **Phase 3 — Proof & polish:** green run + logs + screenshots, tests, README, fresh-clone test.
5. **Phase 4 — Defense prep:** each role presents their own part (A: site + scraping, B: cleaning + data quality, C: DB + Airflow + live demo/logs).

---

## 8. Engineering conventions (for the LLM)

- Python 3.10+; `pandas`, `playwright` (or `selenium`), `sqlite3` (stdlib), `apache-airflow`, `pytest`.
- Code and comments in English; type hints and short docstrings on public functions.
- Use `logging` (`logging.getLogger(__name__)`), not `print`. Log format with timestamp + level; important lines for the "proof" logs: *"Scraped N rows"*, *"Cleaned: N → M rows"*, *"Loaded K rows into car_listings"*, *"Pipeline finished OK"*.
- No hard-coded absolute paths — use `pathlib` and `src/config.py`.
- No secrets in the repo. Be polite to the site: delays, limited pages, no aggressive parallelism.
- Everything must run **headless and non-interactively** (Airflow requirement).
- Pipeline stages must be **idempotent** (re-running does not create duplicates).
- Don't change the interfaces in §4 silently — propose the change, update this file, notify the other roles.
- When helping the user: give code ready to copy-paste, give steps one at a time with a short plain-language explanation of what was done and why.

---

## 9. Known risks

| Risk | Mitigation |
|---|---|
| Anti-bot / captcha / IP block on Kolesa.kz | delays, realistic UA, low volume, headless-but-human-like behavior, stop + log on block; keep a saved HTML/CSV sample as a fallback for tests and demo |
| Selectors change or differ from what's assumed in §4.2 | Role A verifies DOM first; selectors centralized in one dict at the top of `scraper.py` |
| Browser not working inside Airflow environment | Role C tests a headless browser task in Airflow in Phase 1, not at the end |
| Too few rows after cleaning (< 200) | scrape ≥ 500 raw; B logs row loss per step; A can raise `max_pages` |
| Duplicate website with another group (= 0 points) | confirm with the instructor that Kolesa.kz is unique to us; do it now |
| Fields too messy (RU/EN mix, "Сегодня", spaces in numbers) | parametrized parser tests in B's scope |

---

## 10. Final submission checklist

- [ ] Public repo (or instructor has access)
- [ ] `src/scraper.py`, `src/cleaner.py`, `src/loader.py`, `airflow_dag.py`
- [ ] `sql/schema.sql` (table creation script)
- [ ] `data/output.db` with ≥ 200 records
- [ ] DAG: scrape → clean → load, retries + logging, schedule ≤ once/day
- [ ] ≥ 1 successful DAG run with logs/screenshots proving it
- [ ] `README.md`: website description, how to run scraping, how to run Airflow, expected output
- [ ] `requirements.txt`
- [ ] Fresh-clone test passed
- [ ] Defense: each member can explain their part and the whole flow
