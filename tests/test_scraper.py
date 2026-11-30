"""Offline tests for the Kolesa.kz scraper parsing logic.

The fixture is a trimmed copy of a real results page (3 cards + 1 ad block),
so these tests need no network and no browser.
"""

from datetime import datetime
from pathlib import Path

import pytest

import src.scraper as scraper
from src.scraper import (
    RAW_COLUMNS,
    ScraperBlockedError,
    _resolve_out_path,
    build_listing_url,
    looks_blocked,
    parse_listings,
    run_scraper,
    save_csv,
)

FIXTURE = Path(__file__).parent / "fixtures" / "cars_page.html"
SCRAPED_AT = "2026-11-30T12:00:00"


@pytest.fixture(scope="module")
def rows():
    return parse_listings(FIXTURE.read_text(encoding="utf-8"), SCRAPED_AT)


def test_parses_cards_and_skips_ad_block(rows):
    assert len(rows) == 3


def test_rows_have_all_raw_columns(rows):
    for row in rows:
        assert list(row) == RAW_COLUMNS


def test_first_card_values(rows):
    row = rows[0]
    assert row["listing_id"] == "234249033"
    assert row["url"] == "https://kolesa.kz/a/show/234249033"
    assert row["title"] == "Kia Optima"
    assert row["price_raw"] == "3 600 000 ₸"
    assert row["city"] == "Уральск"
    assert row["date_raw"] == "30 ноября"
    assert row["description_raw"].startswith("2016 г., Б/у седан, 2.4 л")
    assert row["scraped_at"] == SCRAPED_AT


def test_required_fields_not_empty(rows):
    for row in rows:
        for col in ("listing_id", "url", "title", "price_raw", "city"):
            assert row[col], f"{col} is empty in {row}"


def test_empty_page_returns_no_rows():
    assert parse_listings("<html><body></body></html>", SCRAPED_AT) == []


@pytest.mark.parametrize(
    "href, expected",
    [
        ("/a/show/123?search_id=abc&advert_position=1", "https://kolesa.kz/a/show/123"),
        ("https://kolesa.kz/a/show/456", "https://kolesa.kz/a/show/456"),
    ],
)
def test_build_listing_url(href, expected):
    assert build_listing_url(href) == expected


def test_looks_blocked():
    normal = FIXTURE.read_text(encoding="utf-8")
    assert not looks_blocked("https://kolesa.kz/cars/", normal)
    assert looks_blocked("https://kolesa.kz/captcha?x=1", "<html></html>")
    assert looks_blocked("https://kolesa.kz/cars/", '<form action="/captcha/check"></form>')


def test_save_csv_with_timestamped_name(tmp_path, rows):
    path = _resolve_out_path(tmp_path, datetime(2026, 11, 30, 12, 0, 0))
    assert path.name == "listings_20261130_120000.csv"
    save_csv(rows, path)
    lines = path.read_text(encoding="utf-8").splitlines()
    assert lines[0] == ",".join(RAW_COLUMNS)
    assert len(lines) == 1 + len(rows)


# --- run_scraper with a fake browser (no network) ----------------------------


class _FakeBrowser:
    def new_context(self, **kwargs):
        return self

    def new_page(self):
        return object()

    def close(self):
        pass


class _FakePlaywright:
    def __init__(self):
        self.chromium = self

    def launch(self, **kwargs):
        return _FakeBrowser()

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False


@pytest.fixture
def fake_browser(monkeypatch):
    """Replace Playwright and sleeps; page 1 returns the fixture (3 cards)."""
    monkeypatch.setattr(scraper, "sync_playwright", _FakePlaywright)
    monkeypatch.setattr(scraper.time, "sleep", lambda s: None)
    html = FIXTURE.read_text(encoding="utf-8")

    def set_pages(fetch):
        monkeypatch.setattr(scraper, "_fetch_page", fetch)

    return html, set_pages


def test_run_scraper_success(tmp_path, fake_browser, caplog):
    html, set_pages = fake_browser
    set_pages(lambda page, n: (html, True) if n == 1 else ("", False))
    with caplog.at_level("INFO"):
        path = run_scraper(max_pages=5, out_path=tmp_path, min_rows=3)
    assert Path(path).exists()
    assert "Scraper finished OK: 3 rows" in caplog.text


def test_run_scraper_raises_below_min_rows(tmp_path, fake_browser):
    html, set_pages = fake_browser
    set_pages(lambda page, n: (html, True) if n == 1 else ("", False))
    with pytest.raises(RuntimeError, match="min_rows"):
        run_scraper(max_pages=5, out_path=tmp_path, min_rows=200)
    # Partial data is still saved for debugging.
    assert len(list(tmp_path.glob("*.csv"))) == 1


def test_run_scraper_raises_when_blocked(tmp_path, fake_browser):
    html, set_pages = fake_browser

    def fetch(page, n):
        if n == 1:
            return html, True
        raise ScraperBlockedError("captcha")

    set_pages(fetch)
    with pytest.raises(RuntimeError, match="blocked"):
        run_scraper(max_pages=5, out_path=tmp_path, min_rows=10)
