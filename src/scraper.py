"""Kolesa.kz car listings scraper (Role A).

Collects listing cards from https://kolesa.kz/cars/ using Playwright
(headless Chromium) and saves them as a raw CSV. Values are kept as they
appear on the site; only surrounding whitespace is collapsed.

Run standalone:
    python -m src.scraper --max-pages 40 --log-file logs/scraper.log
"""

from __future__ import annotations

import argparse
import csv
import logging
import random
import time
from datetime import datetime
from pathlib import Path
from urllib.parse import urljoin, urlsplit

from bs4 import BeautifulSoup
from playwright.sync_api import Error as PlaywrightError
from playwright.sync_api import Page, sync_playwright

logger = logging.getLogger(__name__)

# --- Settings -----------------------------------------------------------------

BASE_URL = "https://kolesa.kz"
LISTING_URL = f"{BASE_URL}/cars/"
PROJECT_ROOT = Path(__file__).resolve().parents[1]
DEFAULT_OUT_DIR = PROJECT_ROOT / "data" / "raw"

USER_AGENT = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36"
)
PAGE_TIMEOUT_MS = 30_000
CARD_WAIT_TIMEOUT_MS = 15_000
# Waiting for "networkidle" only helps JS counters (views) to fill in; it is
# not required, so a timeout here is not treated as a page failure.
NETWORK_IDLE_TIMEOUT_MS = 10_000
MAX_RETRIES = 3
DELAY_RANGE_S = (1.0, 3.0)

# The default sort order of kolesa.kz is reshuffled on every request, so some
# pages repeat already-seen listings (0 new rows). 40 pages give ~500+ unique rows.
DEFAULT_MAX_PAGES = 40
# Fewer unique rows than this means the run is broken (e.g. captcha mid-run).
DEFAULT_MIN_ROWS = 200

# All CSS selectors in one place: if the site layout changes, edit only here.
SELECTORS = {
    "card": "div.a-card[data-id]",
    "link": "a.a-card__link",
    "title": ".a-card__title",
    "price": ".a-card__price",
    "description": ".a-card__description",
    "city": ".a-card__param:not(.a-card__param--date)",
    "date": ".a-card__param--date",
    "views": ".a-card__views",
}

RAW_COLUMNS = [
    "listing_id",
    "url",
    "title",
    "price_raw",
    "city",
    "description_raw",
    "date_raw",
    "views_raw",
    "scraped_at",
]


class ScraperBlockedError(RuntimeError):
    """Raised when the site shows a captcha or blocks the scraper."""


# --- Parsing (pure functions, tested offline on saved HTML) ----------------------


def _text(card, selector: str) -> str:
    """Return the whitespace-collapsed text of the first match, or ''."""
    el = card.select_one(selector)
    return " ".join(el.get_text(" ").split()) if el else ""


def build_listing_url(href: str) -> str:
    """Turn a relative card link into a clean absolute URL (no query string)."""
    parts = urlsplit(urljoin(BASE_URL, href))
    return f"{parts.scheme}://{parts.netloc}{parts.path}"


def parse_listings(html: str, scraped_at: str) -> list[dict[str, str]]:
    """Extract all listing cards from one search-results page.

    Ad blocks between cards have no ``data-id`` and are skipped.
    """
    soup = BeautifulSoup(html, "html.parser")
    rows: list[dict[str, str]] = []
    for card in soup.select(SELECTORS["card"]):
        listing_id = (card.get("data-id") or "").strip()
        link = card.select_one(SELECTORS["link"])
        if not listing_id or link is None or not link.get("href"):
            continue
        rows.append(
            {
                "listing_id": listing_id,
                "url": build_listing_url(link["href"]),
                "title": _text(card, SELECTORS["title"]),
                "price_raw": _text(card, SELECTORS["price"]),
                "city": _text(card, SELECTORS["city"]),
                "description_raw": _text(card, SELECTORS["description"]),
                "date_raw": _text(card, SELECTORS["date"]),
                "views_raw": _text(card, SELECTORS["views"]),
                "scraped_at": scraped_at,
            }
        )
    return rows


def looks_blocked(page_url: str, html: str) -> bool:
    """Detect a captcha / block page (the normal footer mentions reCAPTCHA, so
    only the URL and a captcha form are checked)."""
    if "/captcha" in page_url:
        return True
    soup = BeautifulSoup(html, "html.parser")
    return soup.select_one("form[action*='captcha'], .g-recaptcha, #captcha") is not None


# --- Browser work ----------------------------------------------------------------


def _page_url(page_number: int) -> str:
    return LISTING_URL if page_number == 1 else f"{LISTING_URL}?page={page_number}"


def _scroll_to_bottom(page: Page) -> None:
    """Scroll step by step so lazy-loaded parts of the cards are rendered."""
    for _ in range(10):
        page.mouse.wheel(0, 2000)
        page.wait_for_timeout(200)
        at_bottom = page.evaluate(
            "window.innerHeight + window.scrollY >= document.body.scrollHeight - 50"
        )
        if at_bottom:
            break


def _fetch_page(page: Page, page_number: int) -> tuple[str, bool]:
    """Open one results page and return (html, has_cards). Retries on errors."""
    url = _page_url(page_number)
    last_error: Exception | None = None
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            page.goto(url, wait_until="domcontentloaded", timeout=PAGE_TIMEOUT_MS)
            try:
                page.wait_for_selector(SELECTORS["card"], timeout=CARD_WAIT_TIMEOUT_MS)
            except PlaywrightError:
                html = page.content()
                if looks_blocked(page.url, html):
                    raise ScraperBlockedError(f"Captcha/block page at {page.url}")
                logger.info("Page %d has no listing cards", page_number)
                return html, False
            _scroll_to_bottom(page)
            # View counters are filled in by JavaScript after load.
            try:
                page.wait_for_load_state("networkidle", timeout=NETWORK_IDLE_TIMEOUT_MS)
            except PlaywrightError:
                logger.debug("Page %d: network not idle, using current DOM", page_number)
            return page.content(), True
        except ScraperBlockedError:
            raise
        except PlaywrightError as exc:
            last_error = exc
            wait_s = 2 * attempt
            logger.warning(
                "Page %d attempt %d/%d failed: %s. Retrying in %ds",
                page_number, attempt, MAX_RETRIES, exc, wait_s,
            )
            time.sleep(wait_s)
    raise RuntimeError(f"Page {page_number} failed after {MAX_RETRIES} attempts") from last_error


def _resolve_out_path(out_path: str | Path, started: datetime) -> Path:
    """Accept either a .csv file path or a directory for a timestamped file."""
    path = Path(out_path)
    if path.suffix.lower() != ".csv":
        path = path / f"listings_{started:%Y%m%d_%H%M%S}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    return path


def save_csv(rows: list[dict[str, str]], path: Path) -> None:
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=RAW_COLUMNS)
        writer.writeheader()
        writer.writerows(rows)


def run_scraper(
    max_pages: int = DEFAULT_MAX_PAGES,
    out_path: str | Path = DEFAULT_OUT_DIR,
    min_rows: int = DEFAULT_MIN_ROWS,
) -> str:
    """Scrape up to ``max_pages`` result pages and save a raw CSV.

    Returns the path of the written CSV. Raises ``RuntimeError`` if fewer than
    ``min_rows`` unique rows were collected (the partial CSV is still saved
    for debugging), so an orchestrator marks the task as failed.
    """
    if max_pages < 1:
        raise ValueError("max_pages must be >= 1")
    if min_rows < 1:
        raise ValueError("min_rows must be >= 1")
    started = datetime.now()
    csv_path = _resolve_out_path(out_path, started)
    logger.info(
        "Starting scraper: max_pages=%d, min_rows=%d, output=%s",
        max_pages, min_rows, csv_path,
    )

    rows_by_id: dict[str, dict[str, str]] = {}
    pages_ok = 0
    pages_no_new = 0
    stop_reason = "max_pages reached"
    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=True)
        context = browser.new_context(
            user_agent=USER_AGENT,
            locale="ru-RU",
            viewport={"width": 1366, "height": 900},
        )
        page = context.new_page()
        try:
            for page_number in range(1, max_pages + 1):
                try:
                    html, has_cards = _fetch_page(page, page_number)
                except ScraperBlockedError as exc:
                    logger.error("Stopped: %s", exc)
                    stop_reason = "blocked (captcha)"
                    break
                except RuntimeError as exc:
                    logger.error("Skipping page %d: %s", page_number, exc)
                    continue
                if not has_cards:
                    logger.info("Empty page %d, stopping", page_number)
                    stop_reason = "empty page"
                    break

                scraped_at = datetime.now().isoformat(timespec="seconds")
                page_rows = parse_listings(html, scraped_at)
                new = 0
                for row in page_rows:
                    if row["listing_id"] not in rows_by_id:
                        rows_by_id[row["listing_id"]] = row
                        new += 1
                pages_ok += 1
                if new == 0:
                    pages_no_new += 1
                logger.info(
                    "Page %d: %d cards, %d new, total %d",
                    page_number, len(page_rows), new, len(rows_by_id),
                )
                if page_number < max_pages:
                    time.sleep(random.uniform(*DELAY_RANGE_S))
        finally:
            context.close()
            browser.close()

    total = len(rows_by_id)
    if total:
        save_csv(list(rows_by_id.values()), csv_path)
    logger.info("Scraped %d rows -> %s", total, csv_path if total else "(nothing saved)")
    if total < min_rows:
        raise RuntimeError(
            f"Scraper FAILED: {total} rows < min_rows={min_rows} "
            f"(pages ok: {pages_ok}, stop reason: {stop_reason})"
        )
    logger.info(
        "Scraper finished OK: %d rows, %d pages, %d pages with 0 new rows, stop reason: %s",
        total, pages_ok, pages_no_new, stop_reason,
    )
    return str(csv_path)


def setup_logging(log_file: str | None = None) -> None:
    """Log to stderr and, optionally, also to a file (e.g. logs/scraper.log)."""
    handlers: list[logging.Handler] = [logging.StreamHandler()]
    if log_file:
        Path(log_file).parent.mkdir(parents=True, exist_ok=True)
        handlers.append(logging.FileHandler(log_file, encoding="utf-8"))
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        handlers=handlers,
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="Scrape Kolesa.kz car listings.")
    parser.add_argument("--max-pages", type=int, default=DEFAULT_MAX_PAGES)
    parser.add_argument("--min-rows", type=int, default=DEFAULT_MIN_ROWS)
    parser.add_argument(
        "--out",
        default=str(DEFAULT_OUT_DIR),
        help="Output .csv file or directory (default: data/raw/)",
    )
    parser.add_argument(
        "--log-file",
        default=None,
        help="Also write logs to this file, e.g. logs/scraper.log",
    )
    args = parser.parse_args()
    setup_logging(args.log_file)
    # Any exception propagates -> non-zero exit code -> task marked as failed.
    run_scraper(args.max_pages, args.out, args.min_rows)


if __name__ == "__main__":
    main()
