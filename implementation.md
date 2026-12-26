Build a complete, zero-cost, automated U.S. Congressional Stock Trade Tracker with a mobile-first iPhone Progressive Web App (PWA) dashboard hosted on GitHub Pages.

### 1. Project Architecture & File Structure
Create a clean repository with the following structure:
- `scripts/fetch_trades.py`: Python script that fetches congressional trades, enriches them, and outputs `docs/trades.json`.
- `.github/workflows/update_trades.yml`: GitHub Actions workflow that runs hourly on weekdays, commits updated data to `docs/trades.json`, and sends optional webhook alerts.
- `docs/index.html`: Single-file, mobile-first PWA dashboard (HTML + Tailwind CSS via CDN + Chart.js via CDN + vanilla JS) designed to look and feel like a native iOS app when added to an iPhone Home Screen.
- `docs/manifest.json`: Web app manifest for iOS PWA support.
- `README.md`: Step-by-step setup instructions for GitHub Secrets and GitHub Pages.

### 2. Backend Data Pipeline (`scripts/fetch_trades.py`)
- Fetch recent House and Senate trades from the congressional trading API (use `QUIVER_API_KEY` from environment variables; include a `--mock` flag that generates 25 realistic sample trades across House and Senate if no API key is provided so the frontend can be tested immediately).
- Normalize and enrich every trade into `docs/trades.json` with these exact fields:
  - `id`: unique deterministic hash/string
  - `politician`: full name
  - `chamber`: `"House"` or `"Senate"`
  - `party`: `"D"`, `"R"`, or `"I"`
  - `state_district`: e.g., `"CA-11"` or `"TX"`
  - `committees`: list of strings
  - `ticker`: uppercase stock/asset symbol
  - `company_name`: string
  - `asset_type`: `"Stock"`, `"Option"`, `"Crypto"`, or `"Bond"`
  - `sector`: GICS sector name (e.g., `"Semiconductors"`, `"Defense"`, `"Financials"`, `"Healthcare"`, `"Energy"`, `"Software"`)
  - `transaction`: `"Purchase"`, `"Sale (Full)"`, or `"Sale (Partial)"`
  - `amount_range`: string (e.g., `"$50,001 - $100,000"`)
  - `amount_midpoint`: numeric midpoint for sorting/charting
  - `owner`: `"Self"`, `"Spouse"`, `"Dependent Child"`, or `"Joint"`
  - `trade_date`: `YYYY-MM-DD`
  - `report_date`: `YYYY-MM-DD`
  - `lag_days`: integer (`report_date - trade_date`)
  - `is_late`: boolean (`lag_days > 45`)
  - `is_committee_overlap`: boolean (true if the politician's committees oversee the stock's sector)
  - `price_at_trade`: float (optional/mocked if unavailable)
  - `price_at_report`: float (optional/mocked if unavailable)
  - `drift_pct`: percentage price change between `trade_date` and `report_date`
- Deduplicate against existing `docs/trades.json`, keep the most recent 500 trades sorted by `report_date` descending, and include a top-level `last_updated` ISO timestamp.
- If `DISCORD_WEBHOOK_URL` is set in environment variables, send a clean formatted summary of any newly discovered trades where `amount_midpoint > 15000`.

### 3. iPhone PWA Frontend (`docs/index.html`)
Design an iOS-inspired dark-mode mobile UI (`#000000` background, `#1C1C1E` cards, SF-style system typography, safe-area inset padding for iPhone notch/home bar):
- **iOS Web App Meta Tags:** Include `apple-mobile-web-app-capable`, `black-translucent` status bar, viewport `viewport-fit=cover`, and an inline SVG/canvas data-URI app icon fallback.
- **Sticky Top Header:** App title ("Capitol Flow"), "Last updated" relative timestamp, and a live search bar (filters by ticker, company, or politician).
- **Quick Filter Chips (Horizontal Scroll):** `All`, `Purchases Only`, `Fresh (≤15d)`, `>$50k`, `Committee Overlap`, `Senate`, `House`.
- **4-Tab Bottom Navigation Bar (Fixed iOS Tab Bar):**
  1. **Feed Tab:** Scrollable cards showing Politician + Party/Chamber badge, Ticker + Sector pill, Transaction badge (Green for Purchase, Red for Sale), Dollar Range, Owner tag (`Self`/`Spouse`), Trade Date vs. Report Date, color-coded Lag badge (`≤15d` green, `16–45d` amber, `>45d` red), `Committee Overlap` highlight badge, and `Drift %` since trade date. Tapping a card opens a clean slide-up detail sheet showing full committee list and filing breakdown.
  2. **Tickers Tab:** Aggregated view grouping trades by ticker over the last 30 days, highlighting **Bipartisan / Cluster Activity** (number of distinct lawmakers buying/selling the same ticker) and net estimated volume.
  3. **Sectors Tab:** Interactive Chart.js horizontal bar chart showing Net Buy vs. Sell estimated dollar flow by sector, plus a ranked sector breakdown list below it.
  4. **Lawmakers Tab:** Leaderboard of most active members of Congress showing total trade count, estimated volume, average filing lag in days, and party/chamber breakdown.

### 4. GitHub Actions Workflow (`.github/workflows/update_trades.yml`)
- Trigger on `schedule` (`cron: '15 * * * 1-5'`) and `workflow_dispatch`.
- Run `python scripts/fetch_trades.py`, commit any changes to `docs/trades.json` back to `main`, and handle permissions (`contents: write`) cleanly.

Provide the complete code for every file with no placeholders or omitted functions.
