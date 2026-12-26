# Capitol Flow

A mobile-first dashboard of stock trades disclosed by members of the U.S. Congress. A GitHub Actions job updates the data hourly on weekdays, and GitHub Pages serves it as an app you can add to your iPhone Home Screen.

**It costs nothing to run.** Trades come from the official filings published by the [Clerk of the House](https://disclosures-clerk.house.gov/FinancialDisclosure) and the [Senate](https://efdsearch.senate.gov/search/home/). No API key or account is needed beyond a free GitHub account, as long as the repository is public.

**The script accepts the Senate's access statement for you.** The Senate site asks every visitor to confirm that they understand the legal limits below. The script confirms this each time it runs, so only use it if you accept them.

**Federal law limits how these reports may be used.** They may not be used for commercial purposes (news media are exempt), to set a credit rating, or to solicit money ([5 U.S.C. § 13107](https://www.law.cornell.edu/uscode/text/5/13107)).

## Try it locally

Requires Python 3.9 or later.

```bash
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python scripts/fetch_trades.py
python3 -m http.server -d docs
```

Open <http://localhost:8000>. The first run takes about a minute. Later runs only read new filings.

To see invented sample data instead, run `python3 scripts/fetch_trades.py --mock`. The dashboard shows a banner while sample data is loaded.

## Deploy

### 1. Push to GitHub

Create an empty repository on GitHub, then run this from the project folder:

```bash
git init -b main
echo ".venv/" > .gitignore
git add .
git commit -m "Initial commit"
git remote add origin https://github.com/YOUR-USERNAME/YOUR-REPO.git
git push -u origin main
```

The branch must be called `main`. Pages on a private repository needs a paid GitHub plan, and the published site is normally public even then.

### 2. Turn on GitHub Pages

1. Open **Settings → Pages**.
2. Under **Build and deployment**, set **Source** to **Deploy from a branch**.
3. Choose branch **main** and folder **/docs**, then select **Save**.

The site appears at `https://YOUR-USERNAME.github.io/YOUR-REPO/` after a minute or two.

### 3. Discord alerts (optional)

1. In Discord, open **Channel settings → Integrations → Webhooks → New Webhook** and select **Copy Webhook URL**.
2. On GitHub, open **Settings → Secrets and variables → Actions** and select **New repository secret**.
3. Name it `DISCORD_WEBHOOK_URL` and paste the URL.

You get one message per update that finds new trades with a midpoint above $15,000.

### 4. Run it once

Open **Actions → Update trades → Run workflow**. After that it runs at 15 minutes past each hour, Monday to Friday (UTC). GitHub may start scheduled runs late.

If the commit step fails with a permission error, open **Settings → Actions → General → Workflow permissions** and allow read and write access. A branch protection rule on `main` can also block it.

### 5. Add it to your iPhone

Open the site in Safari, tap **Share**, then **Add to Home Screen**. The app needs a connection to load.

## How to read the data

- **Timing.** The House appears to update its index about once a day. Senate reports appear when they are filed.
- **Amounts are estimates.** Lawmakers disclose a range, so totals use its midpoint. Open-ended ranges use the lower bound.
- **Lag** is the number of days from trade to filing. The legal limit is 45 days.
- **Drift** is the price change from the trade date to the report date, using daily closes from Yahoo Finance. For options it is the underlying stock. Yahoo's feed is unofficial, so some prices are missing. They are retried on later runs.
- **Committee overlap** compares current committee seats with the `COMMITTEE_SECTORS` table in `scripts/fetch_trades.py`. That table is a judgement about jurisdiction. An overlap is not evidence of wrongdoing.
- **Bonds** have no ticker, so they appear as `TREASURY`, `GOVBOND` (state, local and agency) or `CORPBOND`. The Tickers tab leaves them out.

What is missing:

- **Scanned paper filings**, which contain no readable text. In a December 2026 sample they were 29 of 160 House filings.
- **Part of very large filings.** Only the 60 largest trades in a filing are kept, because one filing can list thousands. Change `MAX_TRADES_PER_FILING` to adjust this. Totals for those lawmakers are therefore too low.
- Exchanges, private funds, structured notes, and trades dated after their own filing.

Corrected Senate reports replace the original and keep its report date.

The first two are listed at the bottom of the Feed tab with links to the official documents.

## When something looks wrong

| Symptom | Likely cause |
| --- | --- |
| Workflow warns "read X of Y rows" | A filing has an unusual layout. Compare it with the linked PDF |
| Workflow fails with "filing format may have changed" | The layout of the filings changed. Existing data is kept |
| Workflow warns that the Senate site is unavailable | The site is down or is refusing GitHub's servers. House trades still update, and earlier Senate trades are kept |
| Data commits appear but the site is old | Check that Pages uses **Deploy from a branch**, then look for a warning in the workflow run |
| No Discord message | No new trade was above $15,000, or the secret name is misspelled |

## Files

```
.github/workflows/update_trades.yml   Hourly job
scripts/fetch_trades.py               Fetches, enriches and saves trades
requirements.txt                      One dependency: pypdf
docs/index.html                       The dashboard
docs/manifest.json                    Home Screen app settings
docs/trades.json                      Generated data
```
