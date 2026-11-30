"""Tests for src/cleaner.py (Role B). Run: pytest tests/test_cleaner.py"""

import pandas as pd
import pytest

from src.cleaner import (
    CLEAN_COLUMNS, RAW_COLUMNS, clean_dataframe, normalize_text,
    parse_city, parse_description, parse_price, parse_title, parse_views,
    run_cleaner,
)


@pytest.mark.parametrize("raw,expected", [
    ("4 700 000 ₸", 4700000),
    ("4\u00a0700\u00a0000 ₸", 4700000),
    ("12 500 000 〒", 12500000),
    ("", None), ("Договорная", None), ("0 ₸", None),
])
def test_parse_price(raw, expected):
    assert parse_price(raw) == expected


@pytest.mark.parametrize("title,brand,model", [
    ("Kia Rio", "Kia", "Rio"),
    ("Haval M6 Comfort 1.5T MT", "Haval", "M6 Comfort 1.5T MT"),
    ("Land Rover Range Rover", "Land Rover", "Range Rover"),
    ("Mercedes-Benz E 200 Premium", "Mercedes-Benz", "E 200 Premium"),
    ("ВАЗ (Lada) Granta 2190", "Lada", "Granta 2190"),
    ("BMW M5", "BMW", "M5"),
    ("Li L7", "Li", "L7"),
    ("Newbrand X1 Pro", "Newbrand", "X1 Pro"),
    ("  kia   rio ", "Kia", "rio"),
    ("", None, None),
])
def test_parse_title(title, brand, model):
    assert parse_title(title) == (brand, model)


def test_li_is_not_matched_inside_other_words():
    assert parse_title("Lincoln Navigator")[0] == "Lincoln"


@pytest.mark.parametrize("desc,expected", [
    ("2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, с пробегом 163 000 км, белый, металлик, Машина в хорошем состоянии Все...",
     dict(year=2013, condition="used", body_type="sedan", engine_volume_l=1.6,
          fuel_type="petrol", transmission="automatic", mileage_km=163000)),
    ("2014 г., Б/у кроссовер, 2 л, бензин, КПП механика, 212 000 км",
     dict(year=2014, condition="used", body_type="crossover", engine_volume_l=2.0,
          fuel_type="petrol", transmission="manual", mileage_km=212000)),
    ("2026 г., новый кроссовер, 1.5 л, бензин, КПП механика, дневные ходовые огни, велюр, аудиосистема, bluetooth, климат-ко...",
     dict(year=2026, condition="new", body_type="crossover", engine_volume_l=1.5,
          fuel_type="petrol", transmission="manual", mileage_km=None)),
    ("На заказ, 2026 г., новый седан, 4 л, бензин, КПП автомат, 2 км, черный, металлик",
     dict(year=2026, condition="new", body_type="sedan", engine_volume_l=4.0,
          fuel_type="petrol", transmission="automatic", mileage_km=2)),
    ("2025 г., новый кроссовер, электричество, КПП автомат",
     dict(year=2025, condition="new", body_type="crossover", engine_volume_l=None,
          fuel_type="electric", transmission="automatic", mileage_km=None)),
    ("2007 г., Б/у внедорожник, 2.7 л, газ-бензин, КПП автомат, 260 000 км",
     dict(year=2007, condition="used", body_type="suv", engine_volume_l=2.7,
          fuel_type="petrol_gas", transmission="automatic", mileage_km=260000)),
    ("2020 г., Б/у седан, 2 л, бензин, КПП вариатор, 11 км",
     dict(year=2020, condition="used", body_type="sedan", engine_volume_l=2.0,
          fuel_type="petrol", transmission="cvt", mileage_km=11)),
    ("", dict(year=None, condition=None, body_type=None, engine_volume_l=None,
              fuel_type=None, transmission=None, mileage_km=None)),
])
def test_parse_description(desc, expected):
    assert parse_description(desc, max_year=2027) == expected


def test_truncated_token_is_ignored():
    out = parse_description("2018 г., Б/у седан, 2 л, бензин, КПП автомат, с пробегом 16...", 2027)
    assert out["mileage_km"] is None and out["transmission"] == "automatic"


def test_year_out_of_range_is_null():
    assert parse_description("1850 г., Б/у седан", 2027)["year"] is None
    assert parse_description("2099 г., Б/у седан", 2027)["year"] is None


def test_year_in_free_text_is_not_used():
    assert parse_description("Б/у седан, 2 л, бензин, продаю 2012 г. выпуска", 2027)["year"] is None


@pytest.mark.parametrize("raw,expected", [("21", 21), ("400+", 400), ("", None), ("0", 0)])
def test_parse_views(raw, expected):
    assert parse_views(raw) == expected


def test_parse_city():
    assert parse_city("  алматы ") == "Алматы"
    assert parse_city("Нур-Султан") == "Астана"
    assert parse_city("") is None


def test_normalize_text():
    assert normalize_text(" a\u00a0\u00a0b \n c ") == "a b c"
    assert normalize_text(None) == ""


def _raw_row(i, **kw):
    row = dict(listing_id=str(i), url=f"https://kolesa.kz/a/show/{i}", title="Kia Rio",
               price_raw="4 700 000 ₸", city="Алматы",
               description_raw="2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, 163 000 км",
               date_raw="30 ноября", views_raw="3", scraped_at="2026-11-30T10:35:06")
    row.update(kw)
    return row


def test_clean_dataframe_drops_bad_rows_and_dups():
    raw = pd.DataFrame([
        _raw_row(1), _raw_row(1),                       # duplicate id
        _raw_row(2, price_raw=""),                      # no price
        _raw_row(3, title=""),                          # no brand/model
        _raw_row(4, price_raw="1 ₸"),                   # absurd price
        _raw_row(5, listing_id=""),                     # no id
        _raw_row(6),                                    # near-dup of row 1 (same title/price/city/desc)
        _raw_row(8, title="Toyota Camry"),
    ])
    clean, report = clean_dataframe(raw, min_rows=1)
    assert list(clean.columns) == CLEAN_COLUMNS
    assert set(clean["listing_id"]) == {"1", "8"}
    assert clean["posted_date"].isna().all()
    assert str(clean["price_kzt"].dtype) == "Int64"


def test_missing_columns_raise():
    with pytest.raises(ValueError):
        clean_dataframe(pd.DataFrame({"title": ["x"]}))


def test_too_few_rows_raises():
    with pytest.raises(ValueError):
        clean_dataframe(pd.DataFrame([_raw_row(1)]), min_rows=200)


def test_run_cleaner_end_to_end(tmp_path):
    rows = [_raw_row(i, title=f"Kia Rio {i}") for i in range(250)]
    src = tmp_path / "raw.csv"
    pd.DataFrame(rows, columns=RAW_COLUMNS).to_csv(src, index=False)
    out = tmp_path / "out" / "listings_clean.csv"
    assert run_cleaner(str(src), str(out)) == str(out)
    clean = pd.read_csv(out, dtype={"listing_id": str})
    assert len(clean) == 250 and list(clean.columns) == CLEAN_COLUMNS


def test_run_cleaner_missing_file(tmp_path):
    with pytest.raises(FileNotFoundError):
        run_cleaner(str(tmp_path / "nope.csv"), str(tmp_path / "o.csv"))
