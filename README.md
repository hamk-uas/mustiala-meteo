# Mustiala Open Weather Archive & Static Dashboard

A zero-server GitHub repository that automatically collects **outdoor-only** weather observations from the **Mustiala Netatmo weather station** (HAMK, Tammela, Finland), stores them in a **Zstd-compressed yearly Apache Parquet archive** without git history bloat, and publishes a **static interactive dashboard on GitHub Pages**.

---

## Station & Data Scope

- **Location:** Mustiala, Tammela, Finland (`60.819092° N, 23.771584° E`, altitude `117 m`, timezone `Europe/Helsinki`)
- **Included outdoor sensors:**
  - `NAModule1` (`02:00:00:a2:78:10`): Outdoor temperature (`temp_c`), relative humidity (`humidity_pct`)
  - `NAModule3` (`05:00:00:0a:d0:da`): Rainfall (`rain_mm` hourly; live / 60 min / 24 h in `latest.json`)
  - `NAModule2` (`06:00:00:07:3e:8a`): Wind mean & gust speeds converted from km/h to m/s (`wind_ms`, `gust_ms`), wind/gust direction (`wind_angle_deg`, `gust_angle_deg`; `-1` calm sentinel converted to `NaN`)
  - `NAMain` (`70:ee:50:a4:2d:10`): **Sea-level barometric pressure (`pressure_hpa`) ONLY**
- **Strictly excluded:** All indoor coffee-room measurements from `NAMain` (`Temperature`, `Humidity`, `CO2`, `Noise`, Wi-Fi/home metadata) are never fetched or published.

### Parquet Schema (`hourly_YYYY.parquet`)

Stored with Zstd compression, sorted ascending by `timestamp_utc`, deduplicated:

| Column | Arrow Type | Units / Notes |
|---|---|---|
| `timestamp_utc` | `timestamp[ms, tz=UTC]` | WMO hour-ending convention (`HH+1:00`, matching FMI `PT1H`) |
| `temp_c` | `float32` | Outdoor air temperature (°C) |
| `humidity_pct` | `float32` | Outdoor relative humidity (%) |
| `rain_mm` | `float32` | Hourly accumulated rainfall (mm) |
| `wind_ms` | `float32` | Hourly mean wind speed (`km/h ÷ 3.6`, m/s) |
| `gust_ms` | `float32` | Hourly max gust speed (`km/h ÷ 3.6`, m/s) |
| `wind_angle_deg` | `float32` | Wind direction (degrees; `NaN` when calm) |
| `gust_angle_deg` | `float32` | Gust direction (degrees; `NaN` when calm) |
| `pressure_hpa` | `float32` | Sea-level barometric pressure (hPa) |

### Data Quality Caveats

- **Winter precipitation:** The Netatmo rain gauge is unheated and misses snow/frozen precipitation.
- **Wind exposure:** The wind gauge is partially sheltered and typically reads lower than open-field 10 m WMO stations.
- **Daytime sun exposure:** Strong summer midday sunlight can introduce a slight warm bias.

---

## Python / Google Colab Usage

Once deployed to GitHub Pages, read any yearly Parquet file directly with `pandas` (or `polars` / `duckdb`):

```python
import pandas as pd

url = "https://hamk-uas.github.io/mustiala-meteo/data/hourly_2026.parquet"
df = pd.read_parquet(url)

# Convert UTC hour-ending timestamps to local Finland time if desired
df["timestamp_fi"] = df["timestamp_utc"].dt.tz_convert("Europe/Helsinki")
print(df.tail())
```

To inspect available years and station metadata programmatically:

```python
import requests

manifest = requests.get("https://hamk-uas.github.io/mustiala-meteo/data/manifest.json").json()
for f in manifest["files"]:
    print(f["year"], f["path"], f["rows"], "rows")
```

### Embeddable Cumulative GDD SVG Charts (EN / FI / SV)

Auto-updated, self-contained interactive SVGs of the current year's Cumulative GDD (base +5 °C) are published in three languages:

- **English:** `https://hamk-uas.github.io/mustiala-meteo/data/gdd_current.svg`
- **Finnish:** `https://hamk-uas.github.io/mustiala-meteo/data/gdd_current_fi.svg`
- **Swedish:** `https://hamk-uas.github.io/mustiala-meteo/data/gdd_current_sv.svg`

**Interactive HTML embed (recommended for Moodle / web pages / portals — uses `<iframe>` so LMS sanitizers that strip `<object>` keep interactivity):**
```html
<iframe src="https://hamk-uas.github.io/mustiala-meteo/data/gdd_current_fi.svg" width="880" height="350" style="border:0;max-width:100%;" title="Mustiala GDD"></iframe>
```

**Alternative `<object>` embed (for sites that allow `<object>`):**
```html
<object type="image/svg+xml" data="https://hamk-uas.github.io/mustiala-meteo/data/gdd_current.svg" width="880" height="340">
  <img src="https://hamk-uas.github.io/mustiala-meteo/data/gdd_current.svg" alt="Mustiala Cumulative GDD" />
</object>
```

**Static Markdown / `<img>` embed (no hover interactivity — browsers disable SVG scripts/hover inside `<img>`):**
```markdown
[![Mustiala Cumulative GDD](https://hamk-uas.github.io/mustiala-meteo/data/gdd_current.svg)](https://hamk-uas.github.io/mustiala-meteo/)
```

---

## GitHub Setup Checklist

1. **Create & push the repository** to GitHub (default branch `main`).
2. **Add the two GitHub Actions workflow files** in `.github/workflows/`:
   - `.github/workflows/sync-netatmo.yml` (scheduled hourly sync + crash-safe token rotation + orphan `data` branch + Pages deploy)
   - `.github/workflows/deploy-site.yml` (re-deploys `site/` on pushes to `main` reusing the existing `data` branch)
3. **Enable GitHub Pages:**
   - Go to **Settings → Pages → Build and deployment → Source** and select **GitHub Actions**.
4. **Create a fine-grained Personal Access Token (`GH_SECRETS_PAT`):**
   - Go to **GitHub Settings → Developer settings → Personal access tokens → Fine-grained tokens → Generate new token**.
   - **Repository access:** Only select this repository.
   - **Repository permissions:** `Secrets: Read and write` (no other permissions required).
5. **Add the 4 GitHub Actions Repository Secrets** (**Settings → Secrets and variables → Actions → New repository secret**):
   - `NETATMO_CLIENT_ID` — from [dev.netatmo.com](https://dev.netatmo.com/) → My Apps → App technical parameters
   - `NETATMO_CLIENT_SECRET` — from App technical parameters
   - `NETATMO_REFRESH_TOKEN` — generated in Netatmo's Token Generator with scope `read_station`
   - `GH_SECRETS_PAT` — the fine-grained PAT from step 4
6. **Run the initial backfill:**
   - Go to **Actions → Sync Mustiala Netatmo Data → Run workflow**.
   - Check **`full_backfill = true`** and click **Run workflow**.
   - This populates `hourly_2024.parquet` through the current year on the single-commit orphan `data` branch and deploys the live dashboard to GitHub Pages.

---

## Recovery: If `NETATMO_REFRESH_TOKEN` Ever Expires (`invalid_grant`)

The workflow minimizes token-loss risk by using `concurrency` (`cancel-in-progress: false`) and persisting the rotated `NETATMO_REFRESH_TOKEN` back to GitHub Actions Secrets **before** making any weather API requests.

If a rare infrastructure failure ever causes `invalid_grant`:
1. Open [dev.netatmo.com](https://dev.netatmo.com/) → **My Apps** → your app → **Token Generator**.
2. Select scope **`read_station`** and generate a fresh token pair.
3. Copy the new **Refresh Token** into **Settings → Secrets and variables → Actions → `NETATMO_REFRESH_TOKEN`**.
4. Trigger **Actions → Sync Mustiala Netatmo Data → Run workflow** (`full_backfill = false` is sufficient — incremental sync automatically catches up any gap since the last archived timestamp).

---

## Local Development & Testing

```bash
python -m venv .venv
# Windows PowerShell: .\.venv\Scripts\Activate.ps1
# Linux/macOS: source .venv/bin/activate
pip install -r scripts/requirements.txt pytest
pytest -v
```
