#!/usr/bin/env python3
"""Fetch U.S. congressional stock trades from official filings and write docs/trades.json.

Usage:
    pip install -r requirements.txt
    python scripts/fetch_trades.py          # live data, no API key needed
    python scripts/fetch_trades.py --mock   # 25 sample trades

Every source is free and needs no key:
    Trades      Clerk of the House, Periodic Transaction Reports (official PDFs)
                Senate eFD, Periodic Transaction Reports (official web pages)
    Committees  unitedstates/congress-legislators
    Sectors     S&P 500 constituents CSV, then Yahoo Finance
    Prices      Yahoo Finance daily closes (best effort)

Only filings that have not been read before are downloaded. Enrichment is best
effort: if a source is down the trade is still published, with a null price or an
"Other" sector, and retried on the next run.
"""

from __future__ import annotations

import argparse
import csv
import html
import http.cookiejar
import io
import json
import os
import random
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ElementTree
import zipfile
from bisect import bisect_right
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

OUTPUT_PATH = Path(__file__).resolve().parent.parent / "docs" / "trades.json"

HOUSE_BASE = "https://disclosures-clerk.house.gov/public_disc/"
HOUSE_INDEX_URL = HOUSE_BASE + "financial-pdfs/{year}FD.zip"
HOUSE_FILING_URL = HOUSE_BASE + "ptr-pdfs/{year}/{doc_id}.pdf"
LEGISLATORS_BASE = "https://unitedstates.github.io/congress-legislators/"
SP500_URL = (
    "https://raw.githubusercontent.com/datasets/s-and-p-500-companies/main/data/constituents.csv"
)
YAHOO_CHART_URL = "https://query1.finance.yahoo.com/v8/finance/chart/"
YAHOO_SEARCH_URL = "https://query1.finance.yahoo.com/v1/finance/search"

SENATE_BASE = "https://efdsearch.senate.gov"
SENATE_LOOKBACK_DAYS = 120

MAX_TRADES = 500
# A single filing can list thousands of trades. Keep its largest ones so that one
# lawmaker cannot push everybody else out of the feed.
MAX_TRADES_PER_FILING = 60
PARALLEL_REQUESTS = 4
LATE_AFTER_DAYS = 45
ALERT_MIN_MIDPOINT = 15_000
ALERT_MAX_LINES = 15
MAX_LOOKUPS_PER_RUN = 300  # tickers per enrichment step
MAX_CONSECUTIVE_FAILURES = 5  # stop hammering a source that is down or blocking us
USER_AGENT = "Mozilla/5.0 (compatible; congress-trade-tracker/1.0)"

# Disclosure brackets, lower bound -> upper bound. Used when a filing shows only the low end.
AMOUNT_BRACKETS = {
    1: 1_000,
    1_001: 15_000,
    15_001: 50_000,
    50_001: 100_000,
    100_001: 250_000,
    250_001: 500_000,
    500_001: 1_000_000,
    1_000_001: 5_000_000,
    5_000_001: 25_000_000,
    25_000_001: 50_000_000,
}

# Committee name -> sectors it oversees. This is an editorial judgement about
# jurisdiction, not an official list: edit it freely. Appropriations is limited to
# Defense because it funds everything and would otherwise match every trade.
COMMITTEE_SECTORS = {
    "Agriculture": {"Consumer Staples", "Crypto"},  # CFTC oversight
    "Agriculture, Nutrition, and Forestry": {"Consumer Staples", "Crypto"},
    "Appropriations": {"Defense"},
    "Armed Services": {"Defense"},
    "Banking, Housing, and Urban Affairs": {"Financials", "Real Estate", "Crypto"},
    "Commerce, Science, and Transportation": {
        "Communication Services", "Semiconductors", "Software", "Technology Hardware", "Industrials",
    },
    "Energy and Commerce": {"Energy", "Utilities", "Healthcare", "Communication Services"},
    "Energy and Natural Resources": {"Energy", "Utilities", "Materials"},
    "Environment and Public Works": {"Energy", "Utilities", "Industrials"},
    "Finance": {"Financials", "Healthcare"},
    "Financial Services": {"Financials", "Real Estate", "Crypto"},
    "Foreign Affairs": {"Defense"},
    "Foreign Relations": {"Defense"},
    "Health, Education, Labor, and Pensions": {"Healthcare"},
    "Homeland Security": {"Defense"},
    "Homeland Security and Governmental Affairs": {"Defense"},
    "Intelligence": {"Defense"},
    "Natural Resources": {"Energy", "Materials"},
    "Science, Space, and Technology": {"Semiconductors", "Software", "Defense"},
    "Transportation and Infrastructure": {"Industrials"},
    "Veterans' Affairs": {"Healthcare"},
    "Ways and Means": {"Financials", "Healthcare"},
}

CRYPTO_NAMES = {
    "BTC": "Bitcoin", "ETH": "Ethereum", "SOL": "Solana", "XRP": "XRP", "DOGE": "Dogecoin",
    "ADA": "Cardano", "LTC": "Litecoin", "BCH": "Bitcoin Cash", "AVAX": "Avalanche",
    "LINK": "Chainlink", "DOT": "Polkadot",
}


def log(message: str) -> None:
    print(message, flush=True)


def warn(message: str) -> None:
    """Log a warning, surfaced as an annotation when running in GitHub Actions."""
    prefix = "::warning::" if os.environ.get("GITHUB_ACTIONS") == "true" else "WARNING: "
    print(prefix + message, flush=True)


# --------------------------------------------------------------------------- HTTP


def http_request(url: str, headers: dict | None = None, body: bytes | None = None,
                 timeout: int = 60, attempts: int = 3, opener=None) -> bytes:
    """GET (or POST when body is given), retrying rate limits, 5xx and network errors."""
    send = opener.open if opener else urllib.request.urlopen
    all_headers = {"User-Agent": USER_AGENT, **(headers or {})}
    for attempt in range(1, attempts + 1):
        try:
            request = urllib.request.Request(url, data=body, headers=all_headers)
            with send(request, timeout=timeout) as response:
                return response.read()
        except urllib.error.HTTPError as error:
            if attempt == attempts or (error.code != 429 and error.code < 500):
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError):
            if attempt == attempts:
                raise
        time.sleep(2 ** attempt)
    raise RuntimeError("unreachable")


def http_json(url: str, **kwargs):
    return json.loads(http_request(url, **kwargs))


def fetch_each(function, items: list, what: str):
    """Yield (item, result or exception), a few requests at a time.

    Stops early when a source fails repeatedly. HTTP 400 and 404 mean "no such
    item" rather than an outage, so they do not count.
    """
    failures = 0
    with ThreadPoolExecutor(PARALLEL_REQUESTS) as pool:
        for start in range(0, len(items), PARALLEL_REQUESTS):
            batch = items[start:start + PARALLEL_REQUESTS]
            for item, future in [(item, pool.submit(function, item)) for item in batch]:
                try:
                    result = future.result()
                    failures = 0
                except (OSError, ValueError, KeyError, IndexError, TypeError) as error:
                    result = error
                    missing = isinstance(error, urllib.error.HTTPError) and error.code in {400, 404}
                    failures = 0 if missing else failures + 1
                yield item, result
            if failures >= MAX_CONSECUTIVE_FAILURES:
                warn(f"{what} lookups keep failing. The rest will be retried next run.")
                return
            time.sleep(0.1)


# ----------------------------------------------------------------- Field parsing


def parse_amount(range_text) -> tuple[str, float] | None:
    """Return (display range, midpoint), or None if no amount can be read."""
    text = str(range_text)
    numbers = [float(n.replace(",", "")) for n in re.findall(r"\d[\d,]*(?:\.\d+)?", text)]
    if not numbers:
        return None
    low = numbers[0]
    if re.search(r"over", text, re.I):
        return f"Over ${low:,.0f}", low
    high = numbers[1] if len(numbers) > 1 else AMOUNT_BRACKETS.get(int(low))
    if high is None:
        return f"${low:,.0f}", low  # an exact figure
    return f"${low:,.0f} - ${high:,.0f}", (low + high) / 2


def parse_us_date(value: str) -> date | None:
    try:
        return datetime.strptime(value, "%m/%d/%Y").date()
    except (TypeError, ValueError):
        return None


def party_letter(value) -> str:
    letter = str(value or "").strip()[:1].upper()
    return letter if letter in {"D", "R"} else "I"


def committee_overlap(committees: list[str], sector: str) -> bool:
    return any(sector in COMMITTEE_SECTORS.get(name, ()) for name in committees)


def drift(price_at_trade, price_at_report) -> float | None:
    if not price_at_trade or price_at_report is None:
        return None
    return round((price_at_report - price_at_trade) / price_at_trade * 100, 2)


# ------------------------------------------------------- Legislators & committees


def short_committee_name(name: str) -> str:
    return re.sub(
        r"^(House|Senate|United States Senate|Joint)?\s*"
        r"(Permanent Select |Select |Special )?"
        r"(Committee|Caucus)\s+(on |of )?(the )?",
        "", name,
    ).strip() or name


def surname_key(name) -> str:
    name = re.sub(r",?\s+(Jr|Sr|II|III|IV)\.?$", "", str(name or "").strip())
    plain = unicodedata.normalize("NFKD", name).encode("ascii", "ignore").decode()
    return re.sub(r"[^a-z]", "", plain.lower())


class Lawmakers:
    """Finds the lawmaker behind a filing, with party and full-committee seats."""

    def __init__(self) -> None:
        self.current: list[dict] = []
        self.former: list[dict] | None = None  # loaded only if somebody has left office
        self.seats: dict[str, set[str]] = {}
        try:
            self.current = self._load("legislators-current.json")
            committees = http_json(LEGISLATORS_BASE + "committees-current.json")
            membership = http_json(LEGISLATORS_BASE + "committee-membership-current.json")
        except (OSError, ValueError) as error:
            warn(f"Lawmaker data is incomplete: {error}")
            return
        # Only full committees are listed; subcommittee ids are absent from this map.
        names = {c["thomas_id"]: short_committee_name(c["name"]) for c in committees}
        for committee_id, people in membership.items():
            if committee_id in names:
                for person in people:
                    self.seats.setdefault(person["bioguide"], set()).add(names[committee_id])

    @staticmethod
    def _load(filename: str) -> list[dict]:
        people = http_json(LEGISLATORS_BASE + filename)
        return [person for person in people if person["terms"][-1]["end"] >= "2024"]

    @staticmethod
    def _match(people: list[dict], filing: dict) -> tuple[dict, dict] | None:
        wanted = surname_key(filing["last"])
        matches = []
        for person in people:
            # Somebody who moved to the other chamber is matched on the seat they filed for.
            terms = [t for t in person["terms"] if t["type"] == filing["seat_type"] and t["end"] >= "2024"]
            surname = surname_key(person["name"]["last"])
            if terms and (surname.endswith(wanted) or wanted.endswith(surname)):
                matches.append((person, terms[-1]))
        if filing["seat_type"] == "rep":
            # The House index can carry an outdated district, so use it only to break ties.
            matches = [m for m in matches if m[1]["state"] == filing["state"]]
            if len(matches) > 1:
                matches = [m for m in matches if m[1].get("district") == filing["district"]]
        elif len(matches) > 1:
            # Senate reports give no state. "Rick" must not match "Tim".
            first = surname_key(filing["first"].split(" ")[0])
            matches = [m for m in matches if first and first in {
                surname_key(part) for part in " ".join(
                    str(m[0]["name"].get(k) or "") for k in ("first", "nickname", "official_full")).split()}]
        return matches[0] if len(matches) == 1 else None

    def find(self, filing: dict) -> dict | None:
        match = self._match(self.current, filing)
        if not match:
            if self.former is None:
                try:
                    self.former = self._load("legislators-historical.json")
                except (OSError, ValueError) as error:
                    warn(f"Former lawmaker data unavailable: {error}")
                    self.former = []
            match = self._match(self.former, filing)
        if not match:
            return None
        person, term = match
        name = person["name"]
        in_house = term["type"] == "rep"
        return {
            "politician": name.get("official_full") or f"{name['first']} {name['last']}",
            "chamber": "House" if in_house else "Senate",
            "party": party_letter(term.get("party")),
            # District 0 is an at-large seat.
            "state_district": f"{term['state']}-{term.get('district') or 'AL'}" if in_house else term["state"],
            "committees": sorted(self.seats.get(person["id"]["bioguide"], ())),
        }


# ------------------------------------------------------------- Companies & sectors


def sector_from_gics(sector: str, industry: str) -> str:
    """Collapse GICS sector and sub-industry into the labels used by the dashboard."""
    if "Semiconductor" in industry:
        return "Semiconductors"
    if industry == "Aerospace & Defense":
        return "Defense"
    if sector == "Information Technology":
        software = ("Software", "Internet Services", "IT Consulting")
        return "Software" if any(word in industry for word in software) else "Technology Hardware"
    return {"Health Care": "Healthcare"}.get(sector, sector or "Other")


def sector_from_yahoo(sector: str, industry: str) -> str:
    if "Semiconductor" in industry:
        return "Semiconductors"
    if industry == "Aerospace & Defense":
        return "Defense"
    if sector == "Technology":
        software = "Software" in industry or "Information Technology Services" in industry
        return "Software" if software else "Technology Hardware"
    return {
        "Financial Services": "Financials",
        "Consumer Cyclical": "Consumer Discretionary",
        "Consumer Defensive": "Consumer Staples",
        "Basic Materials": "Materials",
    }.get(sector, sector or "Other")


def yahoo_symbol(ticker: str, asset_type: str) -> str:
    if asset_type == "Crypto":
        return ticker if ticker.endswith("-USD") else f"{ticker}-USD"
    return ticker.replace(".", "-").replace("/", "-")


def load_sp500() -> dict[str, tuple[str, str]]:
    try:
        text = http_request(SP500_URL).decode("utf-8")
    except OSError as error:
        warn(f"S&P 500 sector list unavailable: {error}")
        return {}
    return {
        row["Symbol"].replace(".", "-"): (
            row["Security"], sector_from_gics(row["GICS Sector"], row["GICS Sub-Industry"]))
        for row in csv.DictReader(io.StringIO(text))
    }


def search_company(symbol: str) -> tuple[str, str] | None:
    query = urllib.parse.urlencode({"q": symbol, "quotesCount": 5, "newsCount": 0})
    result = http_json(f"{YAHOO_SEARCH_URL}?{query}", timeout=20, attempts=1)
    for quote in result.get("quotes", []):
        if quote.get("symbol") == symbol:
            name = quote.get("longname") or quote.get("shortname") or symbol
            if quote.get("quoteType") in {"ETF", "MUTUALFUND"}:
                return name, "Funds & ETFs"
            return name, sector_from_yahoo(quote.get("sector") or "", quote.get("industry") or "")
    return None


def add_companies(trades: list[dict]) -> None:
    """Fill company_name and sector: S&P 500 list, then earlier results, then Yahoo.

    company_name starts out as the asset name printed on the filing and keeps that
    value when nothing better is found.
    """
    known = {t["ticker"]: (t["company_name"], t["sector"]) for t in trades
             if t["sector"] != "Other" and t["asset_type"] in {"Stock", "Option"}}
    listed = load_sp500()
    unknown: dict[str, list[dict]] = {}
    for trade in trades:
        if trade["sector"] != "Other":
            continue
        ticker, symbol = trade["ticker"], yahoo_symbol(trade["ticker"], trade["asset_type"])
        if trade["asset_type"] == "Bond":
            trade["sector"] = "Fixed Income"
        elif trade["asset_type"] == "Crypto":
            trade["company_name"], trade["sector"] = CRYPTO_NAMES.get(ticker, ticker), "Crypto"
        elif symbol in listed or ticker in known:
            trade["company_name"], trade["sector"] = listed.get(symbol) or known[ticker]
        else:
            unknown.setdefault(symbol, []).append(trade)

    symbols = list(unknown)[:MAX_LOOKUPS_PER_RUN]
    for symbol, result in fetch_each(search_company, symbols, "Company"):
        if isinstance(result, tuple):
            for trade in unknown[symbol]:
                trade["company_name"], trade["sector"] = result


# -------------------------------------------------------------------------- Prices


def daily_closes(symbol: str, start: date, end: date) -> tuple[list[date], list[float]]:
    def epoch(day: date) -> int:
        return int(datetime(day.year, day.month, day.day, tzinfo=timezone.utc).timestamp())

    query = urllib.parse.urlencode(
        {"period1": epoch(start), "period2": epoch(end + timedelta(days=1)), "interval": "1d"})
    url = f"{YAHOO_CHART_URL}{urllib.parse.quote(symbol)}?{query}"
    result = http_json(url, timeout=20, attempts=1)["chart"]["result"][0]
    offset = result["meta"].get("gmtoffset", 0)
    closes = result["indicators"]["quote"][0].get("close", [])
    rows = [(datetime.fromtimestamp(stamp + offset, timezone.utc).date(), close)
            for stamp, close in zip(result.get("timestamp", []), closes) if close is not None]
    return [row[0] for row in rows], [row[1] for row in rows]


def close_on(days: list[date], closes: list[float], target: date) -> float | None:
    """Last close on or before target, ignoring anything more than a week stale."""
    index = bisect_right(days, target) - 1
    if index < 0 or (target - days[index]).days > 7:
        return None
    return round(closes[index], 2)


def add_prices(trades: list[dict]) -> None:
    """Fill trade-date and report-date closes for trades that lack them.

    Both prices always come from one response so they share the same split
    adjustment. A report dated today waits until the market day is complete.
    For options these are prices of the underlying stock.
    """
    today = datetime.now(timezone.utc).date()
    pending: dict[str, list[dict]] = {}
    for trade in trades:
        if (trade["asset_type"] != "Bond" and trade["price_at_report"] is None
                and trade["trade_date"] <= trade["report_date"] < today.isoformat()):
            pending.setdefault(yahoo_symbol(trade["ticker"], trade["asset_type"]), []).append(trade)

    def closes_for(symbol: str):
        group = pending[symbol]
        start = min(date.fromisoformat(t["trade_date"]) for t in group) - timedelta(days=8)
        return daily_closes(symbol, start, max(date.fromisoformat(t["report_date"]) for t in group))

    for symbol, result in fetch_each(closes_for, list(pending)[:MAX_LOOKUPS_PER_RUN], "Price"):
        if isinstance(result, Exception):
            continue
        for trade in pending[symbol]:
            trade["price_at_trade"] = close_on(*result, date.fromisoformat(trade["trade_date"]))
            trade["price_at_report"] = close_on(*result, date.fromisoformat(trade["report_date"]))
            trade["drift_pct"] = drift(trade["price_at_trade"], trade["price_at_report"])


# ------------------------------------------------------------------- House filings

# Asset codes on House forms: https://fd.house.gov/reference/asset-type-codes.aspx
ASSET_TYPES = {"OP": "Option", "CT": "Crypto", "GS": "Bond", "CS": "Bond"}
OWNERS = {"SP": "Spouse", "JT": "Joint", "DC": "Dependent Child"}
TRANSACTIONS = {"P": "Purchase", "S": "Sale (Full)", "S (partial)": "Sale (Partial)"}

PAGE_BREAK = "<<page>>"
PAGE_HEADER = re.compile(
    r"(?:Filing ID #\d+\s*\n)?ID Owner Asset Transaction\s*\nType\s*\nDate Notification\s*\nDate\s*\n"
    r"Amount Cap\.\s*\nGains >\s*\n\$200\?\s*\n")
DATES = r"\d\d/\d\d/\d{4}\s+\d\d/\d\d/\d{4}"
KIND = r"P|S \(partial\)|S|E"
AMOUNT = r"(?:Spouse/DC\s+)?Over\s+\$[\d,]+|\$[\d,]+(?:\.\d\d)?(?:\s*-\s*\$[\d,]+)?"
# A row that a page break cuts in half puts the end of the asset name after its amount.
SPLIT_ROW = re.compile(
    rf"(?<!\])[ \n](?P<deal>(?:{KIND}) {DATES} (?:{AMOUNT})[ -]*)\n{PAGE_BREAK}\n"
    rf"(?P<asset>(?:[^\n\x00\[]*\n){{0,3}}[^\n\x00\[]*\[\w\w\])(?! *\n?(?:{KIND}) \d)")
ROW = re.compile(
    rf"\[(?P<code>\w\w)\]\s+(?P<kind>{KIND})\s+(?P<traded>\d\d/\d\d/\d{{4}})\s+"
    rf"\d\d/\d\d/\d{{4}}\s+(?P<amount>{AMOUNT})")
# Labels are drawn in a small-caps font whose lowercase letters extract as NUL bytes,
# so "Filing Status: New" arrives as "F\0\0 S\0\0: New".
AMENDED = re.compile(r"F\x00+ S\x00+: Amended")


def load_house_index() -> list[dict]:
    """List the Periodic Transaction Reports filed by representatives."""
    today = datetime.now(timezone.utc).date()
    # Early in the year the new index is nearly empty, so read last year's as well.
    years = [today.year, today.year - 1] if today.month <= 4 else [today.year]
    filings = []
    for year in years:
        try:
            archive = zipfile.ZipFile(io.BytesIO(http_request(HOUSE_INDEX_URL.format(year=year))))
            root = ElementTree.fromstring(archive.read(f"{year}FD.xml"))
        except urllib.error.HTTPError as error:
            if error.code == 404 and len(years) > 1:
                continue  # the new year's index is not published yet
            raise SystemExit(f"ERROR: The House index returned HTTP {error.code}. Data was left unchanged.")
        except (OSError, KeyError, zipfile.BadZipFile, ElementTree.ParseError) as error:
            raise SystemExit(f"ERROR: Could not read the House index. Data was left unchanged. ({error})")
        for member in root:
            field = {child.tag: (child.text or "").strip() for child in member}
            filed = parse_us_date(field.get("FilingDate"))
            if field.get("FilingType") != "P" or not filed or not field.get("DocID", "").isdigit():
                continue
            seat = field.get("StateDst", "")
            filings.append({
                "source": "house", "seat_type": "rep", "revision": 0,
                "doc_id": field["DocID"], "id": f"house-{year}-{field['DocID']}", "filed": filed.isoformat(),
                "first": field.get("First", ""), "last": field.get("Last", ""),
                "state": seat[:2], "district": int(seat[2:]) if seat[2:].isdigit() else 0,
                "url": HOUSE_FILING_URL.format(year=year, doc_id=field["DocID"]),
            })
    if not filings:
        raise SystemExit("ERROR: The House index lists no filings. Data was left unchanged.")
    return filings


def pdf_text(content: bytes) -> str:
    """Extract text, or "" for a scanned paper filing."""
    from pypdf import PdfReader  # imported here so --mock works without it
    from pypdf.errors import PyPdfError
    try:
        return "\n".join(page.extract_text() for page in PdfReader(io.BytesIO(content)).pages)
    except PyPdfError as error:
        raise ValueError(f"unreadable PDF: {error}") from error


def split_asset(text: str) -> tuple[str, str]:
    """Return (owner, asset name) from the text between two transactions."""
    lines = [line.strip() for line in text.split("\n") if line.strip()]
    # The previous row's notes come first. Skip to after the last labelled note.
    notes = [i for i, line in enumerate(lines) if "\x00" in line]
    lines = lines[notes[-1] + 1:] if notes else lines
    for i in range(len(lines) - 1, -1, -1):
        lines[i] = re.sub(r"^\d{8,} ", "", lines[i])  # reference number on amended rows
        code, _, rest = lines[i].partition(" ")
        if code in OWNERS and rest:
            return OWNERS[code], " ".join([rest, *lines[i + 1:]])
    return "Self", " ".join(lines)  # the form leaves the owner blank for the filer


def bond_label(corporate: bool, asset: str) -> str:
    """Bonds have no ticker, so group them under a readable label."""
    if corporate:
        return "CORPBOND"
    return "TREASURY" if re.search(r"\btre(a)?s|t-?bill|\bT-?note", asset, re.I) else "GOVBOND"


def clean_name(asset: str) -> str:
    return re.sub(r"[\s-]*\b(Class [A-Z] )?(Common|Ordinary) (Stock|Shares)\b.*$", "", asset).strip(" -")


def crypto_ticker(asset: str) -> str | None:
    return next((t for t, full in CRYPTO_NAMES.items() if full.lower() in asset.lower()), None)


def parse_house_filing(text: str) -> tuple[list[dict], int]:
    """Read the transactions in one report. Also returns how many rows it contains."""
    text = PAGE_HEADER.sub(PAGE_BREAK + "\n", text)
    text = SPLIT_ROW.sub(lambda m: f"\n{m['asset']} {m['deal']}", text)
    text = text.replace(PAGE_BREAK + "\n", "")
    rows, end = [], 0
    matches = list(ROW.finditer(text))
    for i, match in enumerate(matches):
        owner, asset = split_asset(text[end:match.start()])
        end = match.end()
        following = text[end:matches[i + 1].start() if i + 1 < len(matches) else len(text)]
        symbol = re.search(r"\(([A-Z][A-Z0-9.\-/$]{0,9})\)\s*$", asset)
        name = clean_name(re.sub(r"\s*\([^()]*\)\s*$", "", asset) if symbol else asset)
        asset_type = ASSET_TYPES.get(match["code"], "Stock")
        if asset_type == "Bond":
            ticker = bond_label(match["code"] == "CS", asset)
        elif symbol:
            ticker = symbol[1]
        elif asset_type == "Crypto":
            ticker = crypto_ticker(asset)
        else:
            ticker = None  # private funds, property and other assets that do not trade
        rows.append({
            "row": i + 1, "owner": owner, "ticker": ticker, "company_name": name or ticker,
            "asset_type": asset_type, "transaction": TRANSACTIONS.get(match["kind"]),
            "traded": parse_us_date(match["traded"]), "amount": parse_amount(match["amount"]),
            "amended": bool(AMENDED.search(following)),
        })
    return rows, len(re.findall(DATES, text))


# ------------------------------------------------------------------ Senate filings

SENATE_OWNERS = {"self": "Self", "spouse": "Spouse", "joint": "Joint", "child": "Dependent Child"}


class SenateSite:
    """Reads the Senate's public disclosure site.

    The site asks every visitor to confirm that they understand the legal limits on
    using these reports (5 U.S.C. 13107: no commercial use except by news media, no
    credit rating, no soliciting money). open() confirms this on behalf of whoever
    runs the script, so only run it if you accept those limits.
    """

    def __init__(self) -> None:
        self.cookies = http.cookiejar.CookieJar()
        self.opener = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(self.cookies))

    def request(self, path: str, form: dict | None = None, headers: dict | None = None) -> str:
        body = urllib.parse.urlencode(form).encode() if form else None
        return http_request(SENATE_BASE + path, headers, body, timeout=30, opener=self.opener).decode("utf-8", "replace")

    def open(self) -> None:
        page = self.request("/search/home/")
        token = re.search(r'name="csrfmiddlewaretoken" value="([^"]+)"', page)
        if not token:
            raise ValueError("the agreement form was not found")
        self.request("/search/home/", {"csrfmiddlewaretoken": token[1], "prohibition_agreement": "1"},
                     {"Referer": SENATE_BASE + "/search/home/"})

    def index(self) -> list[dict]:
        """List Periodic Transaction Reports filed by senators."""
        token = next((c.value for c in self.cookies if c.name == "csrftoken"), "")
        since = datetime.now(timezone.utc).date() - timedelta(days=SENATE_LOOKBACK_DAYS)
        filings: list[dict] = []
        while True:
            page = json.loads(self.request("/search/report/data/", {
                "start": len(filings), "length": 100, "report_types": "[11]", "filer_types": "[1]",
                "submitted_start_date": since.strftime("%m/%d/%Y 00:00:00"), "submitted_end_date": "",
                "candidate_state": "", "senator_state": "", "office_id": "", "first_name": "", "last_name": "",
                "order[0][column]": "4", "order[0][dir]": "desc",
            }, {"Referer": SENATE_BASE + "/search/", "X-CSRFToken": token, "X-Requested-With": "XMLHttpRequest"}))
            filings += [self._filing(row) for row in page["data"]]
            if not page["data"] or len(filings) >= page["recordsTotal"]:
                return filings

    @staticmethod
    def _filing(row: list[str]) -> dict:
        first, last, _, link, filed = row
        path = re.search(r'href="(/search/view/(ptr|paper)/([0-9a-fA-F-]+)/)"', link)
        filed_on = parse_us_date(filed)
        if not path or not filed_on:
            raise ValueError("a search result has an unexpected layout")
        # An amendment restates a whole report. Its title carries the original date,
        # which is when the trades were first disclosed.
        amendment = re.search(r"for (\d\d/\d\d/\d{4}) \(Amendment (\d+)\)", link)
        if amendment:
            filed_on = parse_us_date(amendment[1]) or filed_on
        return {
            "source": "senate", "seat_type": "sen", "revision": int(amendment[2]) if amendment else 0,
            "doc_id": path[3].lower(), "id": f"senate-{path[3].lower()}", "filed": filed_on.isoformat(),
            "first": first, "last": last, "paper": path[2] == "paper", "url": SENATE_BASE + path[1],
        }

    def report(self, filing: dict) -> str:
        """Return the report page, or "" for scanned paper."""
        if filing["paper"]:
            return ""
        page = self.request(filing["url"][len(SENATE_BASE):])
        if "Periodic Transaction Report" not in page or "agreement_form" in page:
            raise ValueError("the Senate site did not return the report")
        return page


def senate_asset(name: str, ticker: str, kind: str) -> tuple[str | None, str, str]:
    """Return (ticker, asset name, asset type)."""
    kind = kind.lower()
    if "bond" in kind or "municipal" in kind or "government" in kind or "treasury" in kind:
        return bond_label("corporate" in kind, name), re.sub(r"\s*Rate/Coupon:\s*", " ", name).replace(" Matures:", ", matures"), "Bond"
    name = re.split(r"\s+(?:Option Type|Company|Description):", name)[0]
    if "crypto" in kind:
        return (ticker or crypto_ticker(name)), name, "Crypto"
    if not ticker and kind in {"stock", "stock option"}:
        # Some reports put the symbol in the name: "AAPL - Apple Inc.", "Apple (AAPL)" or just "AAPL".
        found = re.match(r"([A-Z][A-Z.]{0,5})\s?- (.+)", name) or re.fullmatch(r"([A-Z]{1,5})()", name)
        ending = re.fullmatch(r"(.+?) \(([A-Z][A-Z.]{0,5})\)", name)
        if found:
            ticker, name = found[1], found[2] or name
        elif ending:
            name, ticker = ending[1], ending[2]
    return ticker or None, clean_name(name), "Option" if "option" in kind else "Stock"


def parse_senate_filing(page: str) -> tuple[list[dict], int]:
    """Read the transactions in one report. Also returns how many rows it contains."""
    rows, expected = [], 0
    for table_row in re.findall(r"<tr\b.*?</tr>", page, re.S):
        cells = [" ".join(html.unescape(re.sub(r"<[^>]+>", " ", cell)).split())
                 for cell in re.findall(r"<td\b.*?</td>", table_row, re.S)]
        if not cells:
            continue  # the header
        expected += 1
        if len(cells) != 9 or not cells[0].isdigit():
            continue
        number, traded, owner, symbol, asset, kind, transaction, amount, _ = cells
        ticker, name, asset_type = senate_asset(asset, "" if symbol == "--" else symbol.upper(), kind)
        rows.append({
            "row": int(number), "owner": SENATE_OWNERS.get(owner.lower(), "Self"), "ticker": ticker,
            "company_name": name or ticker, "asset_type": asset_type,
            "transaction": transaction if transaction in TRANSACTIONS.values() else None,
            "traded": parse_us_date(traded), "amount": parse_amount(amount), "amended": False,
        })
    return rows, expected


# --------------------------------------------------------------------- Live trades


def build_trade(filing: dict, member: dict, row: dict) -> dict:
    lag = (date.fromisoformat(filing["filed"]) - row["traded"]).days
    return {
        "id": f"{filing['id']}-{row['row']}",
        "politician": member["politician"],
        "chamber": member["chamber"],
        "party": member["party"],
        "state_district": member["state_district"],
        "committees": list(member["committees"]),
        "ticker": row["ticker"],
        "company_name": row["company_name"],
        "asset_type": row["asset_type"],
        "sector": "Other",
        "transaction": row["transaction"],
        "amount_range": row["amount"][0],
        "amount_midpoint": row["amount"][1],
        "owner": row["owner"],
        "trade_date": row["traded"].isoformat(),
        "report_date": filing["filed"],
        "lag_days": lag,
        "is_late": lag > LATE_AFTER_DAYS,
        "is_committee_overlap": False,
        "price_at_trade": None,
        "price_at_report": None,
        "drift_pct": None,
    }


def apply_amendments(trades: dict[str, dict], amended: list[dict]) -> None:
    """Update the original of each corrected House trade, keeping its first report date.

    A correction whose original is older than the feed is ignored: showing it as a
    new trade would report a filing delay that did not happen.
    """
    for fix in sorted(amended, key=lambda t: t["report_date"]):
        for trade in trades.values():
            if (trade["report_date"] <= fix["report_date"] and all(
                    trade[k] == fix[k] for k in ("politician", "ticker", "trade_date", "owner"))):
                for field in ("transaction", "amount_range", "amount_midpoint", "asset_type"):
                    trade[field] = fix[field]
                break


def replace_amended_report(trades: dict[str, dict], restated: list[dict]) -> set[str]:
    """Remove the report that a Senate amendment restates, returning the removed trade ids.

    A senator can file several reports on one day, so pick the most similar one.
    """
    def content(trade: dict) -> tuple:
        return trade["trade_date"], trade["owner"], trade["transaction"], trade["amount_range"]

    if not restated:
        return set()
    target = Counter(content(t) for t in restated)
    candidates: dict[str, list[dict]] = {}
    for trade in trades.values():
        if all(trade[k] == restated[0][k] for k in ("politician", "chamber", "report_date")):
            candidates.setdefault(trade["id"].rsplit("-", 1)[0], []).append(trade)
    overlap = {key: sum((Counter(map(content, group)) & target).values()) for key, group in candidates.items()}
    best = max(overlap, key=overlap.get, default=None)
    if best is None or not overlap[best]:
        return set()
    removed = {trade["id"] for trade in candidates[best]}
    for trade_id in removed:
        del trades[trade_id]
    return removed


def load_senate_index() -> tuple[SenateSite, list[dict] | None]:
    """Open the Senate site. If it is down or blocks us, the House update still runs."""
    site = SenateSite()
    try:
        site.open()
        return site, site.index()
    except (OSError, ValueError, KeyError, TypeError) as error:
        warn(f"The Senate site is unavailable, so only House filings were checked. ({error})")
        return site, None


def build_live(previous: dict) -> tuple[dict, set[str]]:
    """Read new filings, merge them with earlier trades and enrich the result.

    Also returns the ids of trades that only correct ones published by an earlier run.
    """
    trades = {t["id"]: t for t in previous["trades"]}
    processed = set(previous["processed_filings"])
    notices = {n["url"]: n for n in previous["notices"]}
    house = load_house_index()
    senate, senate_filings = load_senate_index()
    index = house + (senate_filings or [])
    # Newest first. On one day, originals come before the amendments that replace them.
    index.sort(key=lambda f: (f["filed"], -f["revision"], f["doc_id"]), reverse=True)
    waiting = [f for f in index if f["doc_id"] not in processed]
    members = Lawmakers() if waiting else None
    amended: list[dict] = []
    already_published = set(trades)
    corrections: set[str] = set()
    read: Counter = Counter()
    skipped = 0

    def feed_is_full(before: str) -> bool:
        return sum(t["report_date"] > before for t in trades.values()) >= MAX_TRADES

    def download(filing: dict) -> str:
        return senate.report(filing) if filing["source"] == "senate" else pdf_text(http_request(filing["url"]))

    downloads = fetch_each(download, waiting, "Filing")
    for filing, text in downloads:
        if feed_is_full(filing["filed"]):
            downloads.close()  # everything after this is older than the feed
            break
        if isinstance(text, Exception):
            warn(f"Could not read {filing['source']} filing {filing['doc_id']}, will retry: {text}")
            continue
        member = members.find(filing)
        if not member:
            warn(f"Skipped {filing['source']} filing {filing['doc_id']}: {filing['last']} is not in the lawmaker data.")
            continue
        read[filing["source"]] += 1
        processed.add(filing["doc_id"])
        notice = {"politician": member["politician"], "report_date": filing["filed"], "url": filing["url"]}
        if not text.strip():
            notices[filing["url"]] = {**notice, "kind": "scanned"}
            continue
        parse = parse_senate_filing if filing["source"] == "senate" else parse_house_filing
        rows, expected = parse(text)
        if len(rows) != expected or not rows:
            warn(f"{filing['source'].title()} filing {filing['doc_id']}: read {len(rows)} of {expected} rows. See {filing['url']}")
        # A trade dated after its own filing is a typo on the form.
        usable = [row for row in rows if row["ticker"] and row["transaction"] and row["amount"]
                  and row["traded"] and row["traded"].isoformat() <= filing["filed"]]
        skipped += len(rows) - len(usable)
        amended += [build_trade(filing, member, row) for row in usable if row["amended"]]
        fresh = [build_trade(filing, member, row) for row in usable if not row["amended"]]
        if filing["revision"] and replace_amended_report(trades, fresh) & already_published:
            corrections |= {t["id"] for t in fresh}
        largest = sorted(fresh, key=lambda t: (t["amount_midpoint"], t["trade_date"]), reverse=True)
        if len(fresh) > MAX_TRADES_PER_FILING:
            notices[filing["url"]] = {**notice, "kind": "trimmed", "shown": MAX_TRADES_PER_FILING, "total": len(fresh)}
        for trade in largest[:MAX_TRADES_PER_FILING]:
            trades[trade["id"]] = trade

    log(f"Read {read['house']} House and {read['senate']} Senate filings. "
        f"Left out {skipped} exchanges, impossible dates and assets without a ticker.")
    if not trades:
        raise SystemExit("ERROR: No trades could be read. The filing format may have changed.")
    apply_amendments(trades, amended)
    ordered = newest_first(trades.values())
    add_companies(ordered)
    add_prices(ordered)
    for trade in ordered:
        trade["is_committee_overlap"] = committee_overlap(trade["committees"], trade["sector"])

    oldest = ordered[-1]["report_date"]
    listed = {f["doc_id"] for f in index}
    if senate_filings is None:
        listed |= {doc_id for doc_id in processed if "-" in doc_id}  # keep Senate progress
    return {
        "trades": ordered,
        "notices": sorted((n for n in notices.values() if n["report_date"] >= oldest),
                          key=lambda n: n["report_date"], reverse=True),
        "processed_filings": sorted(processed & listed),
    }, corrections


# --------------------------------------------------------------------- Mock trades

# Invented lawmakers. The dashboard may be published publicly, and made-up trades
# must never be attributed to real people.
MOCK_MEMBERS = {
    "okafor": ("Danielle Okafor", "House", "D", "CA-11", ["Energy and Commerce", "Small Business"]),
    "whitlock": ("Grant Whitlock", "House", "R", "TX-10", ["Armed Services", "Homeland Security"]),
    "marchetti": ("Paul Marchetti", "House", "D", "NJ-5", ["Financial Services"]),
    "lindqvist": ("Karin Lindqvist", "House", "R", "MN-8", ["Transportation and Infrastructure"]),
    "beaumont": ("Theo Beaumont", "House", "R", "LA-1", ["Natural Resources", "Ways and Means"]),
    "ramaswami": ("Leela Ramaswami", "House", "D", "WA-9", ["Science, Space, and Technology"]),
    "castellano": ("Rita Castellano", "House", "D", "NY-17", ["Foreign Affairs", "Intelligence"]),
    "hargrove": ("Wade Hargrove", "Senate", "R", "OK", ["Armed Services", "Environment and Public Works"]),
    "sorensen": ("Elise Sorensen", "Senate", "D", "CO", ["Finance", "Energy and Natural Resources"]),
    "tillery": ("Marcus Tillery", "Senate", "R", "TN", ["Banking, Housing, and Urban Affairs"]),
    "abernathy": ("June Abernathy", "Senate", "I", "VT", ["Health, Education, Labor, and Pensions", "Budget"]),
    "delacroix": ("Simone Delacroix", "Senate", "D", "RI", ["Commerce, Science, and Transportation"]),
}

MOCK_COMPANIES = {
    "NVDA": ("NVIDIA", "Semiconductors", 142.0), "AMD": ("Advanced Micro Devices", "Semiconductors", 138.0),
    "AVGO": ("Broadcom", "Semiconductors", 176.0), "LMT": ("Lockheed Martin", "Defense", 512.0),
    "RTX": ("RTX Corporation", "Defense", 118.0), "MSFT": ("Microsoft", "Software", 428.0),
    "PLTR": ("Palantir Technologies", "Software", 64.0), "JPM": ("JPMorgan Chase", "Financials", 238.0),
    "GS": ("Goldman Sachs", "Financials", 566.0), "UNH": ("UnitedHealth Group", "Healthcare", 498.0),
    "LLY": ("Eli Lilly", "Healthcare", 780.0), "XOM": ("ExxonMobil", "Energy", 112.0),
    "CVX": ("Chevron", "Energy", 156.0), "CAT": ("Caterpillar", "Industrials", 372.0),
    "AAPL": ("Apple", "Technology Hardware", 229.0), "BTC": ("Bitcoin", "Crypto", 96_400.0),
    "T": ("AT&T", "Fixed Income", None),
}

# member, ticker, asset, transaction, bracket low, owner, days since report, lag
MOCK_ROWS = [
    ("okafor", "NVDA", "Stock", "Purchase", 100_001, "Spouse", 0, 12),
    ("whitlock", "LMT", "Stock", "Purchase", 50_001, "Self", 1, 9),
    ("hargrove", "RTX", "Stock", "Purchase", 15_001, "Joint", 1, 28),
    ("tillery", "JPM", "Stock", "Sale (Partial)", 50_001, "Self", 2, 14),
    ("ramaswami", "NVDA", "Option", "Purchase", 250_001, "Self", 2, 21),
    ("beaumont", "XOM", "Stock", "Purchase", 15_001, "Self", 3, 6),
    ("delacroix", "MSFT", "Stock", "Sale (Full)", 100_001, "Joint", 4, 33),
    ("marchetti", "GS", "Stock", "Purchase", 1_001, "Dependent Child", 5, 44),
    ("lindqvist", "CAT", "Stock", "Purchase", 15_001, "Self", 6, 11),
    ("tillery", "NVDA", "Stock", "Purchase", 15_001, "Spouse", 7, 18),
    ("abernathy", "UNH", "Stock", "Sale (Full)", 50_001, "Self", 8, 52),
    ("sorensen", "CVX", "Stock", "Sale (Partial)", 1_001, "Joint", 9, 25),
    ("castellano", "RTX", "Stock", "Purchase", 1_001, "Self", 10, 15),
    ("whitlock", "NVDA", "Stock", "Sale (Partial)", 15_001, "Self", 12, 30),
    ("okafor", "LLY", "Stock", "Purchase", 50_001, "Self", 13, 7),
    ("tillery", "BTC", "Crypto", "Purchase", 15_001, "Self", 15, 40),
    ("delacroix", "AVGO", "Stock", "Purchase", 100_001, "Spouse", 17, 10),
    ("beaumont", "UNH", "Stock", "Purchase", 15_001, "Joint", 19, 22),
    ("hargrove", "LMT", "Stock", "Sale (Partial)", 1_001, "Self", 21, 61),
    ("ramaswami", "PLTR", "Stock", "Purchase", 1_001, "Self", 23, 13),
    ("marchetti", "JPM", "Stock", "Purchase", 15_001, "Spouse", 26, 45),
    ("sorensen", "AAPL", "Stock", "Sale (Full)", 500_001, "Self", 28, 19),
    ("lindqvist", "T", "Bond", "Purchase", 15_001, "Joint", 33, 27),
    ("castellano", "AMD", "Stock", "Sale (Full)", 15_001, "Spouse", 38, 74),
    ("whitlock", "PLTR", "Stock", "Purchase", 50_001, "Self", 44, 16),
]


def build_mock() -> list[dict]:
    """Build 25 sample trades with dates relative to today."""
    rng = random.Random(42)  # stable numbers between runs
    today = datetime.now(timezone.utc).date()
    trades = []
    for member_key, ticker, asset, transaction, low, owner, days_ago, lag in MOCK_ROWS:
        name, chamber, party, seat, committees = MOCK_MEMBERS[member_key]
        company, sector, base_price = MOCK_COMPANIES[ticker]
        reported = today - timedelta(days=days_ago)
        traded = reported - timedelta(days=lag)
        amount_range, midpoint = parse_amount(f"${low}")
        at_trade = round(base_price * rng.uniform(0.9, 1.1), 2) if base_price else None
        at_report = round(at_trade * rng.uniform(0.9, 1.16), 2) if at_trade else None
        trades.append({
            "id": f"mock-{len(trades) + 1}-{reported}",
            "politician": name,
            "chamber": chamber,
            "party": party,
            "state_district": seat,
            "committees": list(committees),
            "ticker": ticker,
            "company_name": company,
            "asset_type": asset,
            "sector": sector,
            "transaction": transaction,
            "amount_range": amount_range,
            "amount_midpoint": midpoint,
            "owner": owner,
            "trade_date": traded.isoformat(),
            "report_date": reported.isoformat(),
            "lag_days": lag,
            "is_late": lag > LATE_AFTER_DAYS,
            "is_committee_overlap": committee_overlap(committees, sector),
            "price_at_trade": at_trade,
            "price_at_report": at_report,
            "drift_pct": drift(at_trade, at_report),
        })
    return newest_first(trades)


# ----------------------------------------------------------------- Storage & alerts


def newest_first(trades) -> list[dict]:
    ordered = sorted(trades, key=lambda t: (t["report_date"], t["trade_date"], t["id"]), reverse=True)
    return ordered[:MAX_TRADES]


def load_previous() -> dict:
    empty = {"is_mock": False, "trades": [], "notices": [], "processed_filings": []}
    if not OUTPUT_PATH.exists():
        return empty
    try:
        data = json.loads(OUTPUT_PATH.read_text(encoding="utf-8"))
        return {key: data.get(key, default) for key, default in empty.items()}
    except (ValueError, AttributeError) as error:
        raise SystemExit(f"ERROR: {OUTPUT_PATH} is not valid. Fix or delete it, then rerun. ({error})")


def save(result: dict, is_mock: bool) -> None:
    payload = {
        "last_updated": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "is_mock": is_mock,
        "count": len(result["trades"]),
        **result,
    }
    temporary = OUTPUT_PATH.with_suffix(".json.tmp")
    OUTPUT_PATH.parent.mkdir(parents=True, exist_ok=True)
    temporary.write_text(json.dumps(payload, indent=1, ensure_ascii=False) + "\n", encoding="utf-8")
    temporary.replace(OUTPUT_PATH)


def alert_line(trade: dict) -> str:
    icon = "🟢" if trade["transaction"] == "Purchase" else "🔴"
    flags = (" · ⚠️ committee overlap" if trade["is_committee_overlap"] else "") + (
        " · ⏰ late" if trade["is_late"] else "")
    seat = "-".join(filter(None, [trade["party"], trade["state_district"]]))
    return (f"{icon} **{trade['ticker']}** {trade['transaction']} · {trade['amount_range']}\n"
            f"{trade['politician']} ({seat}, {trade['chamber']})"
            f" · filed after {trade['lag_days']}d{flags}")


def send_discord(webhook_url: str, new_trades: list[dict], is_mock: bool) -> None:
    """Post one summary message. A failed alert never fails the run."""
    alerts = sorted((t for t in new_trades if t["amount_midpoint"] > ALERT_MIN_MIDPOINT),
                    key=lambda t: t["amount_midpoint"], reverse=True)
    if not alerts:
        log("No new trades above the alert threshold.")
        return
    lines = [alert_line(trade) for trade in alerts[:ALERT_MAX_LINES]]
    if len(alerts) > ALERT_MAX_LINES:
        lines.append(f"…and {len(alerts) - ALERT_MAX_LINES} more on the dashboard.")
    noun = "trade" if len(alerts) == 1 else "trades"
    title = f"{len(alerts)} new congressional {noun} over ${ALERT_MIN_MIDPOINT:,}"
    body = json.dumps({
        "username": "Capitol Flow",
        "allowed_mentions": {"parse": []},
        "embeds": [{
            "title": ("[SAMPLE DATA] " if is_mock else "") + title,
            "description": "\n\n".join(lines)[:4096],
            "color": 0x0A84FF,
            "footer": {"text": "Amounts are disclosed ranges. Largest first."},
        }],
    }).encode()
    try:
        http_request(webhook_url, headers={"Content-Type": "application/json"}, body=body, timeout=20)
        log(f"Sent Discord alert covering {len(alerts)} trades.")
    except (OSError, ValueError) as error:
        # Only the error type is logged: the URL itself is a secret.
        detail = f"HTTP {error.code}" if isinstance(error, urllib.error.HTTPError) else type(error).__name__
        warn(f"Discord alert failed: {detail}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Update docs/trades.json with congressional trades.")
    parser.add_argument("--mock", action="store_true", help="write 25 sample trades instead of live data")
    use_mock = parser.parse_args().mock

    previous = load_previous()
    if previous["is_mock"] != use_mock:  # sample and live trades are never mixed
        previous = {"trades": [], "notices": [], "processed_filings": []}
    seen = {t["id"] for t in previous["trades"]}

    corrections: set[str] = set()
    if use_mock:
        result = {"trades": build_mock(), "notices": [], "processed_filings": []}
    else:
        result, corrections = build_live(previous)
    save(result, is_mock=use_mock)
    new_trades = [t for t in result["trades"] if t["id"] not in seen | corrections]
    log(f"Wrote {len(result['trades'])} {'sample' if use_mock else 'live'} trades ({len(new_trades)} new).")

    webhook_url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if webhook_url:
        send_discord(webhook_url, new_trades, use_mock)
    return 0


if __name__ == "__main__":
    sys.exit(main())
