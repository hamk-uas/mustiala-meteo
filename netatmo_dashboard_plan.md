# Implementation Plan: Mustiala Netatmo Open Weather Archive & Static Dashboard (GitHub Pages + Actions + Parquet)

## 1. Goal & Architecture Overview

Build a self-contained, zero-server GitHub repository that automatically collects outdoor weather data from the **Mustiala Netatmo weather station**, stores it in a **compressed yearly Parquet archive** without git history bloat, and serves a **static web dashboard on GitHub Pages** alongside direct Parquet/JSON URLs for Python/Colab users.

### Core Design (Option A — Zero Git Bloat + Parquet)
1. **No tokens exposed publicly:** Netatmo OAuth2 credentials (`NETATMO_CLIENT_ID`, `NETATMO_CLIENT_SECRET`, `NETATMO_REFRESH_TOKEN`) stay strictly in private **GitHub Actions Secrets**.
2. **Timer-triggered GitHub Action:** Runs on a schedule (e.g., hourly at an off-peak minute `17 * * * *`), serializes runs via `concurrency` so refresh-token rotation can never race, immediately persists the rotated `NETATMO_REFRESH_TOKEN` back to GitHub Actions Secrets, fetches **outdoor-only** observations, updates only the active year's Parquet file + `latest.json` + `manifest.json`, and publishes the static site + data via GitHub Pages.
3. **Zero git history bloat:** Store the generated archive on a dedicated **single-commit orphan branch `data`** (checked out, updated in place, and force-pushed as a single root commit on each run).
   - Frozen past years (`hourly_2024.parquet`, `hourly_2025.parquet`, …) remain untouched once complete.
   - Repository `.git` size stays tiny forever (~200–300 KB total for years of hourly data).
   - Updating the `data` branch also counts as repo activity so GitHub will not auto-disable the scheduled workflow after 60 days.
4. **Pure static frontend:** Deployed via `actions/deploy-pages` combining `site/` (from `main`) and `data/` (from the `data` branch) into one Pages artifact, so the browser fetches `./data/latest.json` and `./data/hourly_YYYY.parquet` from the same origin (zero CORS issues, instant loads, works even if Netatmo API has a transient outage).

---

## 2. Target Repository Layout

```text
.
├── .github/
│   └── workflows/
│       ├── sync-netatmo.yml       # Scheduled + manual data sync, token rotation, Pages deploy
│       └── deploy-site.yml        # Deploy Pages on pushes to main (reusing existing data branch)
├── scripts/
│   ├── sync_netatmo.py            # Main updater: OAuth refresh, Netatmo fetch, cleanup, Parquet/JSON writer
│   └── requirements.txt           # pyarrow, pandas, requests (or stdlib + pyarrow/pandas)
├── site/
│   ├── index.html                 # Static weather dashboard
│   ├── app.js                     # Loads latest.json + yearly .parquet (via hyparquet) and renders charts
│   └── styles.css                 # Clean responsive styling
├── README.md                      # Setup guide (secrets, initial backfill, Python/Colab usage examples)
└── .gitignore
```

**Orphan `data` branch contents (published to `/data/` on GitHub Pages):**
```text
data/
├── manifest.json                  # Station metadata, units, available yearly Parquet files, last_updated_utc
├── latest.json                    # Latest live snapshot + last 72 hourly readings (for instant dashboard load)
├── hourly_2024.parquet            # Frozen (Zstd compressed)
├── hourly_2025.parquet            # Frozen (Zstd compressed)
└── hourly_2026.parquet            # Active year (incrementally updated)
```

---

## 3. Mustiala Netatmo Station & Data Scope

### Included Modules (Outdoor Weather Only)
- **Station coordinates:** Mustiala, Tammela, Finland — `60.819092° N, 23.771584° E`, altitude `117 m`, timezone `Europe/Helsinki`
- **Main device ID (`NAMain`):** `70:ee:50:a4:2d:10` — **use ONLY for `Pressure`**
- **Outdoor module (`NAModule1`):** `02:00:00:a2:78:10` — `Temperature`, `Humidity`
- **Rain gauge (`NAModule3`):** `05:00:00:0a:d0:da` — `sum_rain` (hourly), `rain_live`/`rain_60min`/`rain_24h` (live snapshot)
- **Wind gauge (`NAModule2`):** `06:00:00:07:3e:8a` — `WindStrength`, `WindAngle`, `GustStrength`, `GustAngle`

### Strictly Excluded Data
- **Do NOT fetch or publish indoor coffee-room data** from `NAMain` (`Temperature`, `Humidity`, `CO2`, `Noise`, Wi-Fi/home metadata). The base unit sits in a coffee room and is not farm/outdoor weather data.

### Data Schema for `hourly_YYYY.parquet`
Use `pyarrow` with **Zstd compression** (`compression="zstd"`), sorted by `timestamp_utc` ascending, deduplicated:

| Column | Arrow / Pandas Type | Units / Notes |
|---|---|---|
| `timestamp_utc` | `timestamp[s, tz=UTC]` | WMO hour-ending convention (`HH+1:00`, matching FMI `PT1H`) |
| `temp_c` | `float32` | Outdoor air temperature (°C) |
| `humidity_pct` | `float32` | Outdoor relative humidity (%) |
| `rain_mm` | `float32` | Hourly accumulated rainfall (mm) |
| `wind_ms` | `float32` | Hourly mean wind speed (`wind_kmh / 3.6`, m/s) |
| `gust_ms` | `float32` | Hourly max gust speed (`gust_kmh / 3.6`, m/s) |
| `wind_angle_deg` | `float32` | Wind direction (degrees; `-1` from Netatmo converted to `NaN`) |
| `gust_angle_deg` | `float32` | Gust direction (degrees; `-1` from Netatmo converted to `NaN`) |
| `pressure_hpa` | `float32` | Sea-level barometric pressure (hPa) |

*(Optional: keep `wind_kmh`/`gust_kmh` out to save space, since `m/s` is standard in Finnish agronomy and matches FMI; document the conversion clearly in `manifest.json` and `README.md`.)*

### Cleanup Rules (Mandatory in `scripts/sync_netatmo.py`)
1. **Timestamp alignment:** Netatmo `getmeasure` with `scale=1hour` returns bucket midpoints (`HH:30:00` UTC covering `[HH:00, HH+1:00)`). Align every timestamp via `floor("h") + 1 hour` so it matches FMI's WMO hour-ending convention.
2. **Empty outage responses:** Netatmo returns `body: []` (JSON list) instead of `{}` (dict) for windows with no data (e.g., the 2024-10-27 to 2025-04-15 outage). Check `isinstance(body, dict)` before iterating.
3. **Pagination & rate limits:** Netatmo `getmeasure` caps responses at `1024` points per call. Query in fixed 40-day UTC windows (`limit=1024`, `optimize=false`, `real_time=false`) with short sleep (`0.15s`) and exponential backoff retries (up to 5 attempts) for HTTP `429`/`500`/`502`/`503` and `ConnectionResetError`.
4. **Wind angle sentinel:** Netatmo reports `-1` for wind/gust angle when wind is calm; convert `< 0` angles to `NaN`.
5. **Unit conversion & precision:** Convert `WindStrength` and `GustStrength` from `km/h` to `m/s` (`÷ 3.6`), cast numeric columns to `float32`.
6. **Incremental merge:** On regular scheduled runs, fetch only a lookback window (e.g., last 7 days, or since `last_timestamp - 48h`) and merge/deduplicate (`keep="last"`) into the existing `hourly_YYYY.parquet` files. Support a `--backfill` flag (or `workflow_dispatch` boolean input `full_backfill`) to rebuild all years starting from `2024-04-26T00:00:00Z`.

---

## 4. OAuth2 Token Rotation & Crash-Safe Secret Persistence

### Required GitHub Actions Secrets
1. `NETATMO_CLIENT_ID` — from [dev.netatmo.com](https://dev.netatmo.com/) → My Apps → App technical parameters
2. `NETATMO_CLIENT_SECRET` — from App technical parameters
3. `NETATMO_REFRESH_TOKEN` — initial token from Netatmo Token Generator (scope: `read_station`)
4. `GH_SECRETS_PAT` — fine-grained Personal Access Token scoped **only** to this repository with `Secrets: Read and write` (needed because the default `GITHUB_TOKEN` cannot update repository secrets)

### Exact Execution Order in `sync-netatmo.yml` (Minimizes Crash Risk)
1. **Workflow concurrency lock:**
   ```yaml
   concurrency:
     group: netatmo-sync
     cancel-in-progress: false
   ```
   Guarantees two runs (e.g., scheduled + manual `workflow_dispatch`) can never execute simultaneously and invalidate each other's rotated refresh token.
2. **Step 1 — Refresh token FIRST (before any weather API calls):**
   - `POST https://api.netatmo.com/oauth2/token` with `grant_type=refresh_token`, `refresh_token`, `client_id`, `client_secret`.
   - Immediately save the newly returned `refresh_token` back to GitHub Actions Secrets via `gh secret set NETATMO_REFRESH_TOKEN` (using `GH_SECRETS_PAT`) **before** calling `getstationsdata` or `getmeasure`.
   - Pass the fresh `access_token` only in-memory / via `$GITHUB_ENV` (masked with `::add-mask::`) to the fetch step — never log or write tokens to disk.
   - If the refresh call fails with `invalid_grant`, fail the workflow loudly with a clear message telling the maintainer to regenerate a token in Netatmo's Token Generator and update `NETATMO_REFRESH_TOKEN`.
3. **Step 2 — Fetch weather data & update Parquet/JSON:**
   - Call `getstationsdata` (with `device_id`) to get the latest live outdoor snapshot (`Outdoor`, `Mustiala sade`, `Mustiala tuuli`, plus `Pressure` only from `NAMain`).
   - Call `getmeasure` (`scale=1hour`) for the incremental lookback window (or full backfill from `2024-04-26` when `full_backfill=true`).
   - Update only affected `hourly_YYYY.parquet` files, regenerate `latest.json` (live snapshot + last 72 hourly rows), and update `manifest.json`.
4. **Step 3 — Atomic force-push of orphan `data` branch:**
   - Create an orphan commit containing only the `data/` directory contents and force-push to `origin data`.
   - Keeps `.git` history to 1 commit permanently.
5. **Step 4 — Build & deploy GitHub Pages artifact:**
   - Assemble `_site/` by copying `site/*` and `data/*` into `_site/data/`.
   - Upload with `actions/upload-pages-artifact` and deploy with `actions/deploy-pages`.

### Secondary Workflow: `deploy-site.yml`
- Triggers on pushes to `main` touching `site/**`.
- Checks out `main` (`site/`) and the `data` branch (`data/`), merges into `_site/`, and deploys to GitHub Pages **without touching Netatmo API or rotating tokens**.

---

## 5. `latest.json` and `manifest.json` Formats

### `data/manifest.json`
```json
{
  "station_name": "Mustiala",
  "location": { "lat": 60.819092, "lon": 23.771584, "altitude_m": 117, "timezone": "Europe/Helsinki" },
  "license_note": "Open outdoor weather data from Mustiala (HAMK). Indoor coffee-room sensors excluded.",
  "timestamp_convention": "UTC hour-ending (matches FMI PT1H WMO convention)",
  "last_updated_utc": "2026-12-02T14:17:05Z",
  "files": [
    { "year": 2024, "path": "hourly_2024.parquet", "rows": 4362, "bytes": 48120 },
    { "year": 2025, "path": "hourly_2025.parquet", "rows": 6102, "bytes": 67410 },
    { "year": 2026, "path": "hourly_2026.parquet", "rows": 8050, "bytes": 89300 }
  ]
}
```

### `data/latest.json`
- `updated_utc`: ISO timestamp of sync
- `current`: latest live outdoor readings (`time_utc`, `temp_c`, `humidity_pct`, `pressure_hpa`, `rain_live_mm`, `rain_60min_mm`, `rain_24h_mm`, `wind_ms`, `gust_ms`, `wind_angle_deg`, `gust_angle_deg`, `battery_percent` per outdoor module for maintenance visibility!)
- `recent_72h`: array of the last 72 hourly records (same fields as Parquet) so the dashboard renders immediately on load before downloading any Parquet file.

---

## 6. Static Web Dashboard (`site/`)

Keep it lightweight, fast, dependency-minimal (CDN ESM modules, no build step required):
- **Libraries:**
  - `hyparquet` + `hyparquet-compressors` (for reading Zstd-compressed `.parquet` files directly in the browser)
  - `Chart.js` (or `Plotly.js`) for interactive zoomable time-series charts
- **UI features:**
  1. **Header & live KPI cards** (from `latest.json`, renders immediately):
     - Temperature (°C), Relative Humidity (%), Rain (last 24 h & 1 h, mm), Wind & Gusts (m/s + compass arrow), Air Pressure (hPa), and "Last updated" timestamp in `Europe/Helsinki` time (with stale-data warning badge if > 2 hours old).
  2. **Range selector:** `Last 72h` (instant from `latest.json`), `Last 30 days`, `Current Year`, or any historical year listed in `manifest.json` (lazy-loads `hourly_YYYY.parquet` on demand and caches in memory).
  3. **Interactive farm-focused charts:**
     - Temperature & Humidity (with optional `+5 °C` growing threshold and `0 °C` frost reference lines)
     - Hourly & Cumulative Rainfall (mm)
     - Wind Speed & Gusts (m/s, with `3 m/s` spraying threshold line)
     - Barometric Pressure (hPa)
  4. **Data quality & caveats footer:**
     - Brief transparent notes for users/students (unheated rain gauge misses winter snow; sheltered wind gauge reads lower than open-field 10 m WMO stations; summer midday sun exposure can warm daytime readings; indoor coffee-room unit excluded).
  5. **Direct download & Python snippet modal/section:**
     - Direct links to each `hourly_YYYY.parquet` and `latest.json`, plus a copyable 3-line Python/Colab snippet:
       ```python
       import pandas as pd
       df = pd.read_parquet("https://<org>.github.io/<repo>/data/hourly_2026.parquet")
       ```

---

## 7. Implementation Steps for the Agent

1. **Scaffold repository structure:** Create `scripts/sync_netatmo.py`, `scripts/requirements.txt`, `site/index.html`, `site/app.js`, `site/styles.css`, `.github/workflows/sync-netatmo.yml`, `.github/workflows/deploy-site.yml`, `.gitignore`, and `README.md`.
2. **Implement `scripts/sync_netatmo.py`:**
   - Support two clean subcommands or modes:
     - `--refresh-only`: exchanges `NETATMO_REFRESH_TOKEN`, prints masked access token to `$GITHUB_ENV` / stdout JSON, and lets the workflow immediately persist the rotated refresh token via `gh secret set`. *(Separating token refresh + secret persistence from data fetching ensures a fetch failure never loses a rotated token.)*
     - `--sync` (with optional `--backfill`, `--start-date`, `--data-dir`): fetches live snapshot (`getstationsdata`) + hourly history (`getmeasure`), cleans/aligns timestamps, merges into yearly Zstd Parquet files, writes `latest.json` and `manifest.json`.
   - Include unit tests (`pytest`) with mocked Netatmo API responses covering:
     - `HH:30` → `HH+1:00` timestamp alignment
     - Empty list `[]` outage handling
     - `-1` wind angle → `NaN` and `km/h` → `m/s` conversion
     - Exclusion of all indoor `NAMain` fields other than `Pressure`
     - Incremental merge deduplication & yearly partitioning
3. **Implement GitHub Actions workflows:**
   - `sync-netatmo.yml`: `schedule` (`17 * * * *`) + `workflow_dispatch` (with `full_backfill` boolean input), `concurrency` group `netatmo-sync`, immediate `gh secret set NETATMO_REFRESH_TOKEN`, orphan `data` branch force-push, and `actions/deploy-pages`.
   - `deploy-site.yml`: triggers on `site/**` changes on `main`, combines with existing `data` branch, deploys Pages.
4. **Implement static dashboard (`site/`):**
   - Load `./data/manifest.json` and `./data/latest.json` on startup.
   - Load `./data/hourly_YYYY.parquet` via `hyparquet` + `hyparquet-compressors` when the user selects longer ranges or past years.
   - Verify locally using `python -m http.server` against sample generated Parquet + JSON fixtures (including Zstd decompression in a real browser!).
5. **Write `README.md`:**
   - Step-by-step setup checklist for the repo owner:
     1. Create GitHub repo and enable **GitHub Pages → Source: GitHub Actions**.
     2. Create fine-grained PAT (`GH_SECRETS_PAT`) with `Secrets: Read and write` on this repo only.
     3. Add the 4 secrets (`NETATMO_CLIENT_ID`, `NETATMO_CLIENT_SECRET`, `NETATMO_REFRESH_TOKEN`, `GH_SECRETS_PAT`).
     4. Run `sync-netatmo.yml` manually once with `full_backfill = true` to populate `2024–present`.
   - Recovery instructions if a rare crash ever invalidates `NETATMO_REFRESH_TOKEN` (generate new pair in Netatmo Token Generator → update `NETATMO_REFRESH_TOKEN` secret → re-run workflow).
   - Python / Google Colab example snippets for reading the published Parquet archive.

---

## 8. Verification Checklist Before Calling Done

- [ ] Unit tests pass for Netatmo response parsing, timestamp alignment, outage handling, indoor-data exclusion, and yearly Parquet partitioning.
- [ ] Generated Parquet files open cleanly in both **pandas** (`pd.read_parquet`) and **browser JS** (`hyparquet` with Zstd) with exact expected columns and dtypes.
- [ ] Static dashboard renders live KPI cards, 72h view, and multi-month/yearly Parquet views with zero console errors when served over HTTP.
- [ ] `sync-netatmo.yml` rotates and persists `NETATMO_REFRESH_TOKEN` *before* fetching weather data, masks all tokens, uses `concurrency`, and leaves `main` git history untouched via the single-commit orphan `data` branch.
- [ ] Zero credentials, tokens, or indoor coffee-room measurements appear anywhere in code, tests, or generated data files.
