import csv
import sqlite3

import pytest

from src import config
from src.loader import convert_row, db_snapshot, init_db, record_run, run_loader

GOOD_ROW = {
    "listing_id": "234249412", "url": "https://kolesa.kz/a/show/234249412",
    "brand": "Kia", "model": "Rio", "year": "2013", "price_kzt": "4700000",
    "city": "Алматы", "mileage_km": "163000", "engine_volume_l": "1.6",
    "fuel_type": "petrol", "transmission": "automatic", "body_type": "sedan",
    "posted_date": "", "scraped_at": "2026-11-30T10:35:06", "condition": "used",
    "views": "0",
}


def make_row(listing_id: str, **changes) -> dict:
    row = {**GOOD_ROW, "listing_id": listing_id,
           "url": f"https://kolesa.kz/a/show/{listing_id}"}
    row.update(changes)
    return row


def write_csv(path, rows, columns=config.CLEAN_COLUMNS):
    with open(path, "w", encoding="utf-8", newline="") as f:
        writer = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        writer.writeheader()
        writer.writerows(rows)
    return str(path)


def count(db, table="car_listings"):
    conn = sqlite3.connect(db)
    try:
        return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]
    finally:
        conn.close()


@pytest.fixture
def db(tmp_path):
    return str(tmp_path / "test.db")



def test_init_db_creates_tables_and_indexes(db):
    init_db(db)
    init_db(db) 
    conn = sqlite3.connect(db)
    names = {r[0] for r in conn.execute("SELECT name FROM sqlite_master")}
    cols = [r[1] for r in conn.execute("PRAGMA table_info(car_listings)")]
    pk = [r[1] for r in conn.execute("PRAGMA table_info(car_listings)") if r[5]]
    conn.close()
    assert {"car_listings", "pipeline_runs"} <= names
    assert {"idx_car_listings_brand", "idx_car_listings_city", "idx_car_listings_price_kzt"} <= names
    assert cols[:len(config.CLEAN_COLUMNS)] == config.CLEAN_COLUMNS
    assert pk == ["listing_id"]


def test_schema_check_constraint_rejects_bad_price(db):
    init_db(db)
    conn = sqlite3.connect(db)
    with pytest.raises(sqlite3.IntegrityError):
        conn.execute(
            "INSERT INTO car_listings (listing_id, url, brand, model, price_kzt, scraped_at, "
            "first_loaded_at, last_loaded_at) VALUES ('1', 'u', 'b', 'm', 0, 't', 't', 't')")
    conn.close()


def test_load_inserts_rows_with_types(tmp_path, db):
    csv_path = write_csv(tmp_path / "clean.csv", [
        make_row("1"),
        make_row("2", mileage_km="", engine_volume_l="", condition="new", fuel_type="electric"),
    ])
    assert run_loader(csv_path, db) == 2
    conn = sqlite3.connect(db)
    row = conn.execute(
        "SELECT year, price_kzt, mileage_km, engine_volume_l, posted_date, views "
        "FROM car_listings WHERE listing_id = '1'").fetchone()
    ev = conn.execute(
        "SELECT mileage_km, engine_volume_l FROM car_listings WHERE listing_id = '2'").fetchone()
    conn.close()
    assert row == (2013, 4700000, 163000, 1.6, None, 0)
    assert ev == (None, None)  


def test_load_is_idempotent_and_updates(tmp_path, db):
    rows = [make_row(str(i)) for i in range(1, 6)]
    csv_path = write_csv(tmp_path / "clean.csv", rows)
    run_loader(csv_path, db, run_id="run1")
    run_loader(csv_path, db, run_id="run2")
    assert count(db) == 5 

    rows[0]["price_kzt"] = "4500000"  
    run_loader(write_csv(tmp_path / "clean2.csv", rows), db, run_id="run3")
    conn = sqlite3.connect(db)
    price = conn.execute("SELECT price_kzt FROM car_listings WHERE listing_id='1'").fetchone()[0]
    run2 = conn.execute(
        "SELECT rows_inserted, rows_updated FROM pipeline_runs WHERE run_id='run2'").fetchone()
    conn.close()
    assert count(db) == 5
    assert price == 4500000
    assert run2 == (0, 5)


def test_bad_rows_are_rejected_not_loaded(tmp_path, db):
    csv_path = write_csv(tmp_path / "clean.csv", [
        make_row("1"),
        make_row("2", price_kzt=""),# missing price
        make_row("3", price_kzt="-5"),# negative price
        make_row("4", brand=""),# missing brand
        make_row("5", year="abc"),# not a number
        make_row("6", condition="broken"),# unknown category
        make_row("", url="x"),# missing id
    ])
    assert run_loader(csv_path, db, run_id="r") == 1
    conn = sqlite3.connect(db)
    rejected = conn.execute("SELECT rows_rejected FROM pipeline_runs WHERE run_id='r'").fetchone()[0]
    conn.close()
    assert count(db) == 1
    assert rejected == 6


def test_pipeline_runs_row_written(tmp_path, db):
    csv_path = write_csv(tmp_path / "clean.csv", [make_row("1"), make_row("2")])
    run_loader(csv_path, db, run_id="scheduled__x", rows_scraped=10)
    conn = sqlite3.connect(db)
    run = conn.execute(
        "SELECT status, rows_scraped, rows_after_cleaning, rows_loaded, finished_at "
        "FROM pipeline_runs WHERE run_id='scheduled__x'").fetchone()
    conn.close()
    assert run[:4] == ("success", 10, 2, 2)
    assert run[4] is not None


def test_record_failed_run_keeps_counts(db):
    record_run(db, "r1", "success", rows_loaded=300)
    record_run(db, "r1", "failed", message="validate failed")
    conn = sqlite3.connect(db)
    status, loaded, msg = conn.execute(
        "SELECT status, rows_loaded, message FROM pipeline_runs WHERE run_id='r1'").fetchone()
    conn.close()
    assert (status, loaded, msg) == ("failed", 300, "validate failed")


def test_missing_file_raises(tmp_path, db):
    with pytest.raises(FileNotFoundError):
        run_loader(str(tmp_path / "nope.csv"), db)


def test_missing_columns_raises(tmp_path, db):
    path = write_csv(tmp_path / "bad.csv", [make_row("1")], columns=["listing_id", "url"])
    with pytest.raises(ValueError, match="missing columns"):
        run_loader(path, db)


def test_no_valid_rows_raises(tmp_path, db):
    path = write_csv(tmp_path / "bad.csv", [make_row("1", price_kzt="")])
    with pytest.raises(ValueError, match="No valid rows"):
        run_loader(path, db)


@pytest.mark.parametrize("field,value", [
    ("year", "1900"), ("mileage_km", "-1"), ("engine_volume_l", "0"), ("views", "-3"),
])
def test_convert_row_range_checks(field, value):
    with pytest.raises(ValueError):
        convert_row(make_row("1", **{field: value}))


def test_convert_row_accepts_float_like_ints():
    row = convert_row(make_row("1", year="2013.0", mileage_km="163000.0"))
    assert row["year"] == 2013 and row["mileage_km"] == 163000


def test_snapshot_runs(tmp_path, db):
    run_loader(write_csv(tmp_path / "clean.csv", [make_row("1")]), db)
    text = db_snapshot(db)
    assert "Rows in car_listings" in text and "Kia" in text
