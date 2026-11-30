"""Role B: cleaning and preprocessing of raw Kolesa.kz listings.

Public API: ``run_cleaner(in_path, out_path) -> str``.

Raw columns (all strings): listing_id, url, title, price_raw, city,
description_raw, date_raw, views_raw, scraped_at.

Notes about the real data (see README "Data notes for cleaning"):
* ``title`` is "<brand> <model> [trim]" and has NO year.
* ``description_raw`` is a comma-separated line such as
  ``"2013 г., Б/у седан, 1.6 л, бензин, КПП автомат, с пробегом 163 000 км, ..."``.
  Fields are parsed by token *shape*, not by position, because some tokens are
  missing (no engine for EVs, no mileage for new cars) and 33 rows start with
  "На заказ, 2026 г.". 256 descriptions are cut with "..." after the params.
* ``date_raw`` is the "bump" date, identical for every row ("30 ноября"), so
  ``posted_date`` cannot be derived from it and is always NULL.
"""

from __future__ import annotations

import argparse
import logging
import re
import unicodedata
from datetime import datetime
from pathlib import Path

import pandas as pd

logger = logging.getLogger(__name__)

MIN_ROWS = 200
MIN_YEAR = 1960
MIN_PRICE_KZT = 100_000
MAX_MILEAGE_KM = 1_500_000
MIN_ENGINE_L, MAX_ENGINE_L = 0.2, 10.0

RAW_COLUMNS = [
    "listing_id", "url", "title", "price_raw", "city",
    "description_raw", "date_raw", "views_raw", "scraped_at",
]

# Final columns: section 4.3 of PROJECT_CONTEXT + two extras (condition, views).
CLEAN_COLUMNS = [
    "listing_id", "url", "brand", "model", "year", "price_kzt", "city",
    "mileage_km", "engine_volume_l", "fuel_type", "transmission", "body_type",
    "posted_date", "scraped_at", "condition", "views",
]

# Longest match wins, so multi-word brands must be listed here.
# Key: lower-case prefix as in the title. Value: canonical brand.
BRANDS = {
    "land rover": "Land Rover", "mercedes-benz": "Mercedes-Benz",
    "mercedes-maybach": "Mercedes-Maybach", "ваз (lada)": "Lada",
    "lada": "Lada", "ваз": "Lada", "газ": "ГАЗ", "уаз": "УАЗ",
    "great wall": "Great Wall",
    "bmw": "BMW", "byd": "BYD", "gac": "GAC", "jac": "JAC", "mg": "MG",
    "baw": "BAW", "baic": "BAIC", "aito": "AITO", "exeed": "EXEED",
    "omoda": "OMODA", "jaecoo": "Jaecoo", "ssangyong": "SsangYong",
    "kia": "Kia", "li": "Li", "xpeng": "Xpeng", "xiaomi": "Xiaomi",
    "rox": "Rox", "tank": "Tank", "jetta": "Jetta", "jetour": "Jetour",
    "deepal": "Deepal", "voyah": "Voyah", "zeekr": "Zeekr", "lynk": "Lynk",
    "soueast": "Soueast", "maextro": "Maextro", "changan": "Changan",
    "chery": "Chery", "geely": "Geely", "haval": "Haval",
    "toyota": "Toyota", "hyundai": "Hyundai", "chevrolet": "Chevrolet",
    "lexus": "Lexus", "subaru": "Subaru", "nissan": "Nissan",
    "volkswagen": "Volkswagen", "audi": "Audi", "renault": "Renault",
    "cadillac": "Cadillac", "mitsubishi": "Mitsubishi", "ford": "Ford",
    "porsche": "Porsche", "daewoo": "Daewoo", "genesis": "Genesis",
    "fiat": "Fiat", "skoda": "Skoda", "infiniti": "Infiniti", "mazda": "Mazda",
    "bentley": "Bentley", "honda": "Honda", "jeep": "Jeep", "opel": "Opel",
    "peugeot": "Peugeot", "ravon": "Ravon", "suzuki": "Suzuki",
    "volvo": "Volvo", "tesla": "Tesla", "citroen": "Citroen",
    "lincoln": "Lincoln", "dodge": "Dodge", "ferrari": "Ferrari",
    "lamborghini": "Lamborghini", "maserati": "Maserati",
}
_BRAND_KEYS = sorted(BRANDS, key=len, reverse=True)

CITY_ALIASES = {
    "алма-ата": "Алматы", "алма ата": "Алматы", "almaty": "Алматы",
    "нур-султан": "Астана", "нурсултан": "Астана", "astana": "Астана",
    "shymkent": "Шымкент",
}

FUEL = {
    "бензин": "petrol", "дизель": "diesel", "газ": "gas",
    "газ-бензин": "petrol_gas", "гибрид": "hybrid", "электричество": "electric",
}
TRANSMISSION = {
    "автомат": "automatic", "механика": "manual",
    "вариатор": "cvt", "робот": "robot",
}
BODY = {
    "седан": "sedan", "кроссовер": "crossover", "внедорожник": "suv",
    "хэтчбек": "hatchback", "универсал": "wagon", "пикап": "pickup",
    "минивэн": "minivan", "лифтбек": "liftback", "купе": "coupe",
    "кабриолет": "convertible", "фургон": "van", "микровэн": "microvan",
    "микроавтобус": "minibus",
}
CONDITION = {"новый": "new", "б/у": "used"}

_YEAR_RE = re.compile(r"(?<!\d)((?:19|20)\d{2})\s*г\.")
_ENGINE_RE = re.compile(r"^(\d{1,2}(?:[.,]\d)?)\s*л$")
_MILEAGE_RE = re.compile(r"^(?:с пробегом\s+)?(\d[\d ]*)\s*км$", re.IGNORECASE)
_CONDITION_BODY_RE = re.compile(r"^(новый|б/у)\s+(.+)$", re.IGNORECASE)
_TRANSMISSION_RE = re.compile(r"^кпп\s+(.+)$", re.IGNORECASE)


# --------------------------------------------------------------------------
# Single-value parsers (pure functions, covered by tests)
# --------------------------------------------------------------------------
def normalize_text(value: object) -> str:
    """Trim, replace non-breaking/odd spaces and collapse whitespace."""
    if value is None or (isinstance(value, float) and pd.isna(value)):
        return ""
    text = unicodedata.normalize("NFKC", str(value))
    return re.sub(r"\s+", " ", text.replace("\u00a0", " ")).strip()


def parse_price(price_raw: object) -> int | None:
    """'4 700 000 ₸' -> 4700000. Returns None if there are no digits or <= 0."""
    digits = re.sub(r"\D", "", normalize_text(price_raw))
    if not digits:
        return None
    value = int(digits)
    return value if value > 0 else None


def parse_title(title: object) -> tuple[str | None, str | None]:
    """'Haval M6 Comfort 1.5T MT' -> ('Haval', 'M6 Comfort 1.5T MT').

    Brand is matched against the BRANDS list (longest prefix first) so that
    'Land Rover' or 'Mercedes-Benz' are not split. Unknown brands fall back to
    the first word.
    """
    text = normalize_text(title)
    if not text:
        return None, None
    lower = text.lower()
    for key in _BRAND_KEYS:
        if lower == key or lower.startswith(key + " "):
            brand, model = BRANDS[key], text[len(key):].strip()
            break
    else:
        first, _, model = text.partition(" ")
        brand = first if first.isupper() else first.capitalize()
    return brand, (model or None)


def parse_city(city: object) -> str | None:
    text = normalize_text(city)
    if not text:
        return None
    return CITY_ALIASES.get(text.lower(), text[0].upper() + text[1:])


def parse_views(views_raw: object) -> int | None:
    """'21' -> 21, '400+' -> 400. Empty -> None."""
    digits = re.sub(r"\D", "", normalize_text(views_raw))
    return int(digits) if digits else None


def parse_description(description_raw: object, max_year: int) -> dict:
    """Split the params line into structured fields.

    Works token by token (split on commas) and recognises each token by its
    shape, so it does not depend on field order or on a trailing '...'.
    Missing or unknown parts come back as None.
    """
    out = {
        "year": None, "condition": None, "body_type": None,
        "engine_volume_l": None, "fuel_type": None,
        "transmission": None, "mileage_km": None,
    }
    text = normalize_text(description_raw)
    if not text:
        return out

    # Year: only look at the head ("2013 г." or "На заказ, 2026 г."), so a
    # year mentioned in free text later on is never picked up.
    head = ", ".join(text.split(", ")[:2])
    m = _YEAR_RE.search(head)
    if m and MIN_YEAR <= int(m.group(1)) <= max_year:
        out["year"] = int(m.group(1))

    tokens = [t.strip() for t in text.split(",")]
    if text.endswith("..."):  # last token is cut off, never trust it
        tokens = tokens[:-1]

    for tok in tokens:
        low = tok.lower()
        if m_cb := _CONDITION_BODY_RE.match(tok):
            if out["condition"] is None:
                out["condition"] = CONDITION[m_cb.group(1).lower()]
                out["body_type"] = BODY.get(m_cb.group(2).lower())
        elif m_en := _ENGINE_RE.match(low):
            if out["engine_volume_l"] is None:
                vol = float(m_en.group(1).replace(",", "."))
                if MIN_ENGINE_L <= vol <= MAX_ENGINE_L:
                    out["engine_volume_l"] = vol
        elif low in FUEL:
            out["fuel_type"] = out["fuel_type"] or FUEL[low]
        elif m_tr := _TRANSMISSION_RE.match(low):
            out["transmission"] = out["transmission"] or TRANSMISSION.get(m_tr.group(1))
        elif m_mi := _MILEAGE_RE.match(low):
            if out["mileage_km"] is None:
                km = int(re.sub(r"\D", "", m_mi.group(1)))
                if km <= MAX_MILEAGE_KM:
                    out["mileage_km"] = km
    return out


# --------------------------------------------------------------------------
# Pipeline
# --------------------------------------------------------------------------
def _log_step(report: list[tuple[str, int]], name: str, df: pd.DataFrame) -> None:
    prev = report[-1][1] if report else None
    report.append((name, len(df)))
    if prev is None:
        logger.info("Step '%s': %d rows", name, len(df))
    else:
        logger.info("Step '%s': %d -> %d rows (removed %d)", name, prev, len(df), prev - len(df))


def clean_dataframe(
    raw: pd.DataFrame, min_rows: int = MIN_ROWS
) -> tuple[pd.DataFrame, list[tuple[str, int]]]:
    """Clean a raw DataFrame. Returns (clean_df, per-step row counts)."""
    missing = [c for c in RAW_COLUMNS if c not in raw.columns]
    if missing:
        raise ValueError(f"Raw data is missing columns: {missing}")

    report: list[tuple[str, int]] = []
    df = raw[RAW_COLUMNS].copy()
    for col in RAW_COLUMNS:
        df[col] = df[col].map(normalize_text)
    _log_step(report, "loaded", df)

    # Before-profile (for the README / defense)
    empty = {c: int((df[c] == "").sum()) for c in RAW_COLUMNS if (df[c] == "").any()}
    logger.info("Empty values per raw column: %s", empty or "none")
    logger.info("Distinct date_raw values: %s (bump date, posted_date stays NULL)",
                df["date_raw"].unique().tolist()[:5])

    # 1. duplicates by key
    df = df[df["listing_id"] != ""]
    _log_step(report, "drop empty listing_id", df)
    df = df.drop_duplicates(subset="listing_id", keep="first")
    _log_step(report, "drop duplicate listing_id", df)

    # 2. parsing
    scraped = pd.to_datetime(df["scraped_at"], errors="coerce")
    df["scraped_at"] = scraped.dt.strftime("%Y-%m-%dT%H:%M:%S")
    year_now = int(scraped.dt.year.max()) if scraped.notna().any() else datetime.now().year
    max_year = year_now + 1

    df["price_kzt"] = df["price_raw"].map(parse_price)
    brand_model = df["title"].map(parse_title)
    df["brand"] = brand_model.map(lambda x: x[0])
    df["model"] = brand_model.map(lambda x: x[1])
    df["city"] = df["city"].map(parse_city)
    df["views"] = df["views_raw"].map(parse_views)
    parsed = pd.DataFrame(
        [parse_description(d, max_year) for d in df["description_raw"]], index=df.index
    )
    df = pd.concat([df, parsed], axis=1)
    df["posted_date"] = None  # not derivable, see module docstring

    # 3. missing required values
    df = df.dropna(subset=["price_kzt", "brand", "model", "scraped_at"])
    _log_step(report, "drop missing price/brand/model/scraped_at", df)
    df = df[df["url"] != ""]
    _log_step(report, "drop empty url", df)

    # 4. validation
    df = df[df["price_kzt"] >= MIN_PRICE_KZT]
    _log_step(report, f"drop price < {MIN_PRICE_KZT}", df)

    # 5. near-duplicates (same ad re-posted under another id)
    df = df.drop_duplicates(subset=["url"]).drop_duplicates(
        subset=["title", "price_kzt", "city", "description_raw"]
    )
    _log_step(report, "drop near-duplicates", df)

    for col in ("year", "price_kzt", "mileage_km", "views"):
        df[col] = df[col].astype("Int64")
    df["engine_volume_l"] = df["engine_volume_l"].astype("float64")
    df = df[CLEAN_COLUMNS].reset_index(drop=True)

    nulls = {c: int(df[c].isna().sum()) for c in CLEAN_COLUMNS if df[c].isna().any()}
    logger.info("NULL counts in clean data: %s", nulls)
    if len(df) < min_rows:
        raise ValueError(f"Only {len(df)} rows after cleaning, expected at least {min_rows}")
    return df, report


def _write_report(path: Path, report: list[tuple[str, int]], df: pd.DataFrame) -> None:
    lines = ["# Cleaning report", "", "| Step | Rows after step |", "|---|---|"]
    lines += [f"| {name} | {n} |" for name, n in report]
    lines += ["", "| Column | NULL count |", "|---|---|"]
    lines += [f"| {c} | {int(df[c].isna().sum())} |" for c in CLEAN_COLUMNS]
    path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def run_cleaner(in_path: str, out_path: str) -> str:
    """Clean a raw listings CSV and write the clean CSV.

    Returns ``out_path``. Raises FileNotFoundError / ValueError on bad input
    or if fewer than MIN_ROWS rows remain.
    """
    src, dst = Path(in_path), Path(out_path)
    if not src.is_file():
        raise FileNotFoundError(f"Raw CSV not found: {src}")
    raw = pd.read_csv(src, dtype=str, keep_default_na=False, encoding="utf-8-sig")
    logger.info("Read %s: shape %s", src, raw.shape)

    clean, report = clean_dataframe(raw)

    dst.parent.mkdir(parents=True, exist_ok=True)
    clean.to_csv(dst, index=False, encoding="utf-8")
    _write_report(dst.with_name(dst.stem + "_report.md"), report, clean)
    logger.info("Cleaned: %d -> %d rows", len(raw), len(clean))
    logger.info("Saved clean CSV to %s", dst)
    return str(dst)


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    p = argparse.ArgumentParser(description="Clean raw Kolesa.kz listings CSV")
    p.add_argument("--in-path", help="raw CSV (default: newest data/raw/listings_*.csv)")
    p.add_argument("--out-path", default="data/processed/listings_clean.csv")
    args = p.parse_args()
    in_path = args.in_path
    if not in_path:
        files = sorted(Path("data/raw").glob("listings_*.csv"))
        if not files:
            raise SystemExit("No raw CSV found in data/raw/")
        in_path = str(files[-1])
    run_cleaner(in_path, args.out_path)


if __name__ == "__main__":
    main()
