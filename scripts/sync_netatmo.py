#!/usr/bin/env python3
"""Mustiala Netatmo outdoor weather archive sync & OAuth2 token refresh tool.

Modes:
  --refresh-only   Exchange NETATMO_REFRESH_TOKEN for a new access/refresh token pair.
                   Designed to run BEFORE data fetching so the workflow can persist
                   the rotated refresh token immediately.
  --sync           Fetch live snapshot (getstationsdata) + hourly archive (getmeasure)
                   for outdoor modules only, update yearly Zstd Parquet files, and
                   regenerate latest.json and manifest.json.
"""

from __future__ import annotations

import argparse
import html
import json
import math
import os
import sys
import time
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any
from zoneinfo import ZoneInfo

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests

# ---------------------------------------------------------------------------
# Mustiala Netatmo Station Configuration (Outdoor Weather Only)
# ---------------------------------------------------------------------------
STATION_NAME = "Mustiala"
STATION_LOCATION = {
    "lat": 60.819092,
    "lon": 23.771584,
    "altitude_m": 117,
    "timezone": "Europe/Helsinki",
}
LICENSE_NOTE = (
    "Open outdoor weather data from Mustiala (HAMK). "
    "Indoor coffee-room sensors excluded."
)
TIMESTAMP_CONVENTION = "UTC hour-ending (matches FMI PT1H WMO convention)"

MAIN_DEVICE_ID = "70:ee:50:a4:2d:10"      # NAMain — Pressure ONLY
OUTDOOR_MODULE_ID = "02:00:00:a2:78:10"   # NAModule1 — Temperature, Humidity
RAIN_MODULE_ID = "05:00:00:0a:d0:da"      # NAModule3 — Rainfall
WIND_MODULE_ID = "06:00:00:07:3e:8a"      # NAModule2 — Wind & Gusts

ARCHIVE_START_UTC = datetime(2024, 4, 26, 0, 0, 0, tzinfo=timezone.utc)

NETATMO_TOKEN_URL = "https://api.netatmo.com/oauth2/token"
NETATMO_STATIONS_URL = "https://api.netatmo.com/api/getstationsdata"
NETATMO_MEASURE_URL = "https://api.netatmo.com/api/getmeasure"

WINDOW_DAYS = 40
REQUEST_SLEEP_S = 0.15
MAX_RETRIES = 5
RETRYABLE_STATUS_CODES = {429, 500, 502, 503}

PARQUET_COLUMNS = [
    "timestamp_utc",
    "temp_c",
    "humidity_pct",
    "rain_mm",
    "wind_ms",
    "gust_ms",
    "wind_angle_deg",
    "gust_angle_deg",
    "pressure_hpa",
]

FLOAT_COLUMNS = [c for c in PARQUET_COLUMNS if c != "timestamp_utc"]

PARQUET_SCHEMA = pa.schema(
    [
        pa.field("timestamp_utc", pa.timestamp("ms", tz="UTC")),
        pa.field("temp_c", pa.float32()),
        pa.field("humidity_pct", pa.float32()),
        pa.field("rain_mm", pa.float32()),
        pa.field("wind_ms", pa.float32()),
        pa.field("gust_ms", pa.float32()),
        pa.field("wind_angle_deg", pa.float32()),
        pa.field("gust_angle_deg", pa.float32()),
        pa.field("pressure_hpa", pa.float32()),
    ]
)

UNITS_METADATA = {
    "temp_c": "°C",
    "humidity_pct": "%",
    "rain_mm": "mm",
    "wind_ms": "m/s (converted from Netatmo km/h ÷ 3.6)",
    "gust_ms": "m/s (converted from Netatmo km/h ÷ 3.6)",
    "wind_angle_deg": "degrees (0–360, NaN when calm)",
    "gust_angle_deg": "degrees (0–360, NaN when calm)",
    "pressure_hpa": "hPa (sea-level)",
}


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def to_iso_utc(dt: datetime) -> str:
    return dt.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def clean_angle(value: Any) -> float | None:
    """Convert Netatmo wind/gust angle; negative sentinel (-1) becomes None/NaN."""
    if value is None:
        return None
    try:
        angle = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(angle) or angle < 0:
        return None
    return angle


def kmh_to_ms(value: Any) -> float | None:
    if value is None:
        return None
    try:
        speed = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(speed):
        return None
    return speed / 3.6


def to_float_or_none(value: Any) -> float | None:
    if value is None:
        return None
    try:
        num = float(value)
    except (TypeError, ValueError):
        return None
    if math.isnan(num):
        return None
    return num


def align_hour_ending_utc(epoch_seconds: int | float) -> datetime:
    """Align Netatmo 1hour bucket midpoint (HH:30:00) to WMO hour-ending (HH+1:00)."""
    dt = datetime.fromtimestamp(float(epoch_seconds), tz=timezone.utc)
    floored = dt.replace(minute=0, second=0, microsecond=0)
    return floored + timedelta(hours=1)


def request_with_retry(
    session: requests.Session,
    method: str,
    url: str,
    *,
    max_retries: int = MAX_RETRIES,
    backoff_base: float = 1.0,
    **kwargs: Any,
) -> requests.Response:
    """Execute HTTP request with exponential backoff on rate limits & transient errors."""
    kwargs.setdefault("timeout", 30)
    last_exc: Exception | None = None
    for attempt in range(max_retries):
        try:
            resp = session.request(method, url, **kwargs)
            if resp.status_code in RETRYABLE_STATUS_CODES:
                wait_s = backoff_base * (2**attempt)
                retry_after = resp.headers.get("Retry-After")
                if retry_after:
                    try:
                        wait_s = max(wait_s, float(retry_after))
                    except ValueError:
                        pass
                if attempt < max_retries - 1:
                    time.sleep(wait_s)
                    continue
            return resp
        except (ConnectionResetError, requests.exceptions.ConnectionError, requests.exceptions.Timeout) as exc:
            last_exc = exc
            if attempt < max_retries - 1:
                time.sleep(backoff_base * (2**attempt))
                continue
            raise
    if last_exc is not None:
        raise last_exc
    raise RuntimeError(f"Request failed after {max_retries} attempts: {url}")


# ---------------------------------------------------------------------------
# OAuth2 Token Refresh
# ---------------------------------------------------------------------------
def refresh_oauth_token(
    client_id: str,
    client_secret: str,
    refresh_token: str,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    """Exchange a Netatmo refresh_token for a new access_token and refresh_token."""
    sess = session or requests.Session()
    resp = request_with_retry(
        sess,
        "POST",
        NETATMO_TOKEN_URL,
        data={
            "grant_type": "refresh_token",
            "refresh_token": refresh_token,
            "client_id": client_id,
            "client_secret": client_secret,
        },
    )

    try:
        payload = resp.json()
    except ValueError:
        payload = {"error": resp.text}

    if resp.status_code != 200 or "access_token" not in payload or "refresh_token" not in payload:
        error_code = payload.get("error", "")
        if error_code == "invalid_grant":
            raise RuntimeError(
                "Netatmo OAuth2 refresh failed with 'invalid_grant'. "
                "The stored NETATMO_REFRESH_TOKEN is expired or was already rotated. "
                "Generate a new token pair in Netatmo's Token Generator (scope: read_station) "
                "and update the NETATMO_REFRESH_TOKEN GitHub Actions secret."
            )
        raise RuntimeError(
            f"Netatmo OAuth2 refresh failed (HTTP {resp.status_code}): "
            f"{error_code or 'unknown_error'}"
        )

    return {
        "access_token": str(payload["access_token"]),
        "refresh_token": str(payload["refresh_token"]),
        "expires_in": payload.get("expires_in"),
    }


def _emit_github_output(name: str, value: str, output_path: str) -> None:
    with open(output_path, "a", encoding="utf-8") as fh:
        fh.write(f"{name}={value}\n")


def run_refresh_only(output_json: bool = False) -> None:
    client_id = os.environ.get("NETATMO_CLIENT_ID", "").strip()
    client_secret = os.environ.get("NETATMO_CLIENT_SECRET", "").strip()
    refresh_token = os.environ.get("NETATMO_REFRESH_TOKEN", "").strip()

    missing = [
        name
        for name, val in [
            ("NETATMO_CLIENT_ID", client_id),
            ("NETATMO_CLIENT_SECRET", client_secret),
            ("NETATMO_REFRESH_TOKEN", refresh_token),
        ]
        if not val
    ]
    if missing:
        raise RuntimeError(f"Missing required environment variables: {', '.join(missing)}")

    tokens = refresh_oauth_token(client_id, client_secret, refresh_token)

    is_gha = os.environ.get("GITHUB_ACTIONS", "").lower() == "true"
    if is_gha:
        print(f"::add-mask::{tokens['access_token']}", flush=True)
        print(f"::add-mask::{tokens['refresh_token']}", flush=True)

    github_output = os.environ.get("GITHUB_OUTPUT")
    if github_output:
        _emit_github_output("access_token", tokens["access_token"], github_output)
        _emit_github_output("refresh_token", tokens["refresh_token"], github_output)

    if output_json:
        print(json.dumps(tokens))
    else:
        print("Successfully refreshed Netatmo OAuth2 tokens.", file=sys.stderr)


# ---------------------------------------------------------------------------
# Netatmo Data Fetching & Parsing (Outdoor Only)
# ---------------------------------------------------------------------------
def parse_live_snapshot(stations_payload: dict[str, Any]) -> dict[str, Any]:
    """Extract ONLY outdoor weather observations + NAMain Pressure from getstationsdata.

    Strictly excludes indoor NAMain Temperature, Humidity, CO2, Noise, Wi-Fi/home metadata.
    """
    devices = stations_payload.get("body", {}).get("devices", [])
    main_device = None
    for dev in devices:
        if dev.get("_id") == MAIN_DEVICE_ID:
            main_device = dev
            break
    if main_device is None and devices:
        main_device = devices[0]
    if main_device is None:
        return {}

    main_dash = main_device.get("dashboard_data") or {}
    modules = {m.get("_id"): m for m in (main_device.get("modules") or []) if isinstance(m, dict)}

    outdoor_mod = modules.get(OUTDOOR_MODULE_ID) or {}
    rain_mod = modules.get(RAIN_MODULE_ID) or {}
    wind_mod = modules.get(WIND_MODULE_ID) or {}

    outdoor_dash = outdoor_mod.get("dashboard_data") or {}
    rain_dash = rain_mod.get("dashboard_data") or {}
    wind_dash = wind_mod.get("dashboard_data") or {}

    # Pick most recent timestamp across outdoor modules (fallback to main pressure timestamp)
    timestamps = [
        ts
        for ts in (
            outdoor_dash.get("time_utc"),
            rain_dash.get("time_utc"),
            wind_dash.get("time_utc"),
            main_dash.get("time_utc"),
        )
        if isinstance(ts, (int, float))
    ]
    latest_ts_iso = (
        to_iso_utc(datetime.fromtimestamp(max(timestamps), tz=timezone.utc))
        if timestamps
        else None
    )

    battery_percent: dict[str, int | None] = {
        "outdoor": outdoor_mod.get("battery_percent"),
        "rain": rain_mod.get("battery_percent"),
        "wind": wind_mod.get("battery_percent"),
    }

    wind_ms = kmh_to_ms(wind_dash.get("WindStrength"))
    gust_ms = kmh_to_ms(wind_dash.get("GustStrength"))

    return {
        "time_utc": latest_ts_iso,
        "temp_c": to_float_or_none(outdoor_dash.get("Temperature")),
        "humidity_pct": to_float_or_none(outdoor_dash.get("Humidity")),
        "pressure_hpa": to_float_or_none(main_dash.get("Pressure")),
        "rain_live_mm": to_float_or_none(rain_dash.get("Rain")),
        "rain_60min_mm": to_float_or_none(rain_dash.get("sum_rain_1")),
        "rain_24h_mm": to_float_or_none(rain_dash.get("sum_rain_24")),
        "wind_ms": round(wind_ms, 2) if wind_ms is not None else None,
        "gust_ms": round(gust_ms, 2) if gust_ms is not None else None,
        "wind_angle_deg": clean_angle(wind_dash.get("WindAngle")),
        "gust_angle_deg": clean_angle(wind_dash.get("GustAngle")),
        "battery_percent": battery_percent,
    }


def fetch_live_snapshot(
    access_token: str,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    sess = session or requests.Session()
    resp = request_with_retry(
        sess,
        "GET",
        NETATMO_STATIONS_URL,
        headers={"Authorization": f"Bearer {access_token}"},
        params={"device_id": MAIN_DEVICE_ID},
    )
    resp.raise_for_status()
    return parse_live_snapshot(resp.json())


def parse_measure_body(
    body: Any,
    field_names: list[str],
) -> dict[datetime, dict[str, float | None]]:
    """Parse a Netatmo getmeasure `body` payload into {hour_ending_utc: {field: val}}.

    Handles empty outage responses where Netatmo returns `body: []` instead of `{}`.
    """
    if not isinstance(body, dict):
        return {}

    parsed: dict[datetime, dict[str, float | None]] = {}
    for ts_str, values in body.items():
        if not isinstance(values, list):
            continue
        try:
            ts_epoch = int(ts_str)
        except (TypeError, ValueError):
            continue
        aligned_dt = align_hour_ending_utc(ts_epoch)
        row: dict[str, float | None] = {}
        for idx, name in enumerate(field_names):
            raw_val = values[idx] if idx < len(values) else None
            row[name] = to_float_or_none(raw_val)
        parsed[aligned_dt] = row
    return parsed


def iter_utc_windows(
    start_utc: datetime,
    end_utc: datetime,
    window_days: int = WINDOW_DAYS,
) -> list[tuple[datetime, datetime]]:
    """Split [start_utc, end_utc] into fixed UTC windows (default 40 days <= 1024 hours)."""
    windows: list[tuple[datetime, datetime]] = []
    cur = start_utc.astimezone(timezone.utc)
    end = end_utc.astimezone(timezone.utc)
    step = timedelta(days=window_days)
    while cur < end:
        nxt = min(cur + step, end)
        windows.append((cur, nxt))
        cur = nxt
    return windows


def fetch_module_hourly(
    access_token: str,
    *,
    device_id: str,
    module_id: str | None,
    types: list[str],
    start_utc: datetime,
    end_utc: datetime,
    session: requests.Session | None = None,
    sleep_s: float = REQUEST_SLEEP_S,
) -> dict[datetime, dict[str, float | None]]:
    """Fetch 1hour Netatmo measures for one module across 40-day windows."""
    sess = session or requests.Session()
    combined: dict[datetime, dict[str, float | None]] = {}
    windows = iter_utc_windows(start_utc, end_utc)

    for idx, (win_start, win_end) in enumerate(windows):
        params: dict[str, Any] = {
            "device_id": device_id,
            "scale": "1hour",
            "type": ",".join(types),
            "date_begin": int(win_start.timestamp()),
            "date_end": int(win_end.timestamp()),
            "limit": 1024,
            "optimize": "false",
            "real_time": "false",
        }
        if module_id is not None:
            params["module_id"] = module_id

        resp = request_with_retry(
            sess,
            "GET",
            NETATMO_MEASURE_URL,
            headers={"Authorization": f"Bearer {access_token}"},
            params=params,
        )
        resp.raise_for_status()
        payload = resp.json()
        body = payload.get("body")
        combined.update(parse_measure_body(body, types))

        if sleep_s > 0 and idx < len(windows) - 1:
            time.sleep(sleep_s)

    return combined


def build_hourly_dataframe(
    outdoor_data: dict[datetime, dict[str, float | None]],
    rain_data: dict[datetime, dict[str, float | None]],
    wind_data: dict[datetime, dict[str, float | None]],
    pressure_data: dict[datetime, dict[str, float | None]],
) -> pd.DataFrame:
    """Combine cleaned outdoor module series into the canonical Parquet DataFrame."""
    all_timestamps = sorted(
        set(outdoor_data) | set(rain_data) | set(wind_data) | set(pressure_data)
    )
    if not all_timestamps:
        return empty_hourly_dataframe()

    records: list[dict[str, Any]] = []
    for ts in all_timestamps:
        out = outdoor_data.get(ts, {})
        rain = rain_data.get(ts, {})
        wind = wind_data.get(ts, {})
        pres = pressure_data.get(ts, {})
        records.append(
            {
                "timestamp_utc": ts,
                "temp_c": out.get("Temperature"),
                "humidity_pct": out.get("Humidity"),
                "rain_mm": rain.get("sum_rain"),
                "wind_ms": kmh_to_ms(wind.get("WindStrength")),
                "gust_ms": kmh_to_ms(wind.get("GustStrength")),
                "wind_angle_deg": clean_angle(wind.get("WindAngle")),
                "gust_angle_deg": clean_angle(wind.get("GustAngle")),
                "pressure_hpa": pres.get("Pressure"),
            }
        )

    df = pd.DataFrame(records, columns=PARQUET_COLUMNS)
    return normalize_hourly_dataframe(df)


def empty_hourly_dataframe() -> pd.DataFrame:
    data: dict[str, Any] = {
        "timestamp_utc": pd.Series(dtype="datetime64[ms, UTC]"),
    }
    for col in FLOAT_COLUMNS:
        data[col] = pd.Series(dtype="float32")
    return pd.DataFrame(data, columns=PARQUET_COLUMNS)


def normalize_hourly_dataframe(df: pd.DataFrame) -> pd.DataFrame:
    """Ensure exact column order, UTC millisecond timestamps, float32 values, sorted & deduped."""
    if df.empty:
        return empty_hourly_dataframe()

    out = df.copy()
    for col in PARQUET_COLUMNS:
        if col not in out.columns:
            out[col] = math.nan
    out = out[PARQUET_COLUMNS]

    out["timestamp_utc"] = pd.to_datetime(out["timestamp_utc"], utc=True).dt.as_unit("ms")
    for col in FLOAT_COLUMNS:
        out[col] = pd.to_numeric(out[col], errors="coerce").astype("float32")

    out = (
        out.dropna(subset=["timestamp_utc"])
        .drop_duplicates(subset=["timestamp_utc"], keep="last")
        .sort_values("timestamp_utc", ascending=True)
        .reset_index(drop=True)
    )
    return out


# ---------------------------------------------------------------------------
# Parquet & JSON Persistence
# ---------------------------------------------------------------------------
def write_yearly_parquet(df: pd.DataFrame, path: Path) -> None:
    normalized = normalize_hourly_dataframe(df)
    table = pa.Table.from_pandas(normalized, schema=PARQUET_SCHEMA, preserve_index=False)
    pq.write_table(table, path, compression="zstd")


def read_yearly_parquet(path: Path) -> pd.DataFrame:
    table = pq.read_table(path)
    return normalize_hourly_dataframe(table.to_pandas())


def find_latest_archived_timestamp(data_dir: Path) -> datetime | None:
    parquet_files = sorted(data_dir.glob("hourly_*.parquet"))
    if not parquet_files:
        return None
    for path in reversed(parquet_files):
        df = read_yearly_parquet(path)
        if not df.empty:
            ts = df["timestamp_utc"].iloc[-1]
            return ts.to_pydatetime().astimezone(timezone.utc)
    return None


def merge_into_yearly_parquets(
    new_df: pd.DataFrame,
    data_dir: Path,
    *,
    replace_all: bool = False,
) -> list[int]:
    """Partition `new_df` by UTC year and merge/deduplicate into `hourly_YYYY.parquet`."""
    data_dir.mkdir(parents=True, exist_ok=True)
    normalized = normalize_hourly_dataframe(new_df)
    if normalized.empty:
        return []

    updated_years: list[int] = []
    for year, year_df in normalized.groupby(normalized["timestamp_utc"].dt.year):
        year_int = int(year)
        target = data_dir / f"hourly_{year_int}.parquet"
        if target.exists() and not replace_all:
            existing_df = read_yearly_parquet(target)
            merged = pd.concat([existing_df, year_df], ignore_index=True)
            merged = normalize_hourly_dataframe(merged)
        else:
            merged = normalize_hourly_dataframe(year_df)
        write_yearly_parquet(merged, target)
        updated_years.append(year_int)

    return sorted(updated_years)


def load_recent_hours(data_dir: Path, hours: int = 72) -> list[dict[str, Any]]:
    """Load the last `hours` hourly records across the most recent yearly Parquet files."""
    parquet_files = sorted(data_dir.glob("hourly_*.parquet"))
    if not parquet_files:
        return []

    # At most the last two yearly files are needed for 72 hours (handles Jan 1 boundary)
    frames = [read_yearly_parquet(p) for p in parquet_files[-2:]]
    combined = normalize_hourly_dataframe(pd.concat(frames, ignore_index=True))
    recent = combined.tail(hours)

    records: list[dict[str, Any]] = []
    for row in recent.itertuples(index=False):
        item: dict[str, Any] = {
            "timestamp_utc": to_iso_utc(row.timestamp_utc.to_pydatetime()),
        }
        for col in FLOAT_COLUMNS:
            val = getattr(row, col)
            if val is None or pd.isna(val):
                item[col] = None
            else:
                item[col] = round(float(val), 2)
        records.append(item)
    return records


def compute_yearly_gdd_series(
    df: pd.DataFrame,
    *,
    year: int,
    base_c: float = 5.0,
    tz_name: str = "Europe/Helsinki",
) -> dict[str, Any]:
    """Compute daily and cumulative GDD (base +5 °C) for a calendar year in `tz_name`."""
    days_in_year = (date(year + 1, 1, 1) - date(year, 1, 1)).days
    if df.empty or "temp_c" not in df.columns:
        return {
            "year": year,
            "base_c": base_c,
            "days_in_year": days_in_year,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
            "daily": [],
        }

    valid = df.dropna(subset=["timestamp_utc", "temp_c"]).copy()
    if valid.empty:
        return {
            "year": year,
            "base_c": base_c,
            "days_in_year": days_in_year,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
            "daily": [],
        }

    local_ts = valid["timestamp_utc"].dt.tz_convert(ZoneInfo(tz_name))
    valid = valid.loc[local_ts.dt.year == year].copy()
    if valid.empty:
        return {
            "year": year,
            "base_c": base_c,
            "days_in_year": days_in_year,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
            "daily": [],
        }

    valid["local_date"] = local_ts.loc[valid.index].dt.date
    daily_mean = valid.groupby("local_date")["temp_c"].mean().sort_index()

    jan1 = date(year, 1, 1)
    cum = 0.0
    growing_days = 0
    daily_rows: list[dict[str, Any]] = []
    for d, t_mean in daily_mean.items():
        t_val = float(t_mean)
        gdd_d = max(0.0, t_val - base_c)
        if gdd_d > 0.0:
            growing_days += 1
        cum += gdd_d
        daily_rows.append(
            {
                "day_idx": (d - jan1).days,
                "date": d.isoformat(),
                "temp_mean": round(t_val, 1),
                "gdd_day": round(gdd_d, 1),
                "cum_gdd": round(cum, 1),
            }
        )

    return {
        "year": year,
        "base_c": base_c,
        "days_in_year": days_in_year,
        "cumulative_gdd": round(cum, 1),
        "growing_days": growing_days,
        "days_with_data": len(daily_rows),
        "last_date": daily_rows[-1]["date"] if daily_rows else None,
        "daily": daily_rows,
    }


def compute_yearly_gdd(
    df: pd.DataFrame,
    *,
    year: int,
    base_c: float = 5.0,
    tz_name: str = "Europe/Helsinki",
) -> dict[str, Any]:
    """Compute cumulative Growing Degree Days summary (Finnish tehoisa lämpösumma, base +5 °C)."""
    series = compute_yearly_gdd_series(df, year=year, base_c=base_c, tz_name=tz_name)
    return {
        "year": series["year"],
        "base_c": series["base_c"],
        "cumulative_gdd": series["cumulative_gdd"],
        "growing_days": series["growing_days"],
        "days_with_data": series["days_with_data"],
        "last_date": series["last_date"],
    }


def _nice_ceil(value: float, step: float) -> float:
    if value <= 0:
        return step
    return math.ceil(value / step) * step


SVG_I18N: dict[str, dict[str, Any]] = {
    "en": {
        "filename": "gdd_current.svg",
        "title": "Mustiala — Cumulative GDD {year} (Base +{base} °C)",
        "subtitle": "Total: {total} °Cd · {days} growing days · Σ max(0, Tmean − {base} °C) · Updated {updated} EET/EEST",
        "leg_cum": "Cumulative GDD (°Cd)",
        "leg_day": "Daily GDD (°Cd/day)",
        "ax_cum": "Cumulative °Cd",
        "ax_day": "Daily °Cd",
        "months": ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"],
        "month_tip": "{month} {year}: +{gdd:.1f} °Cd (Cumulative: {cum:.1f} °Cd)",
        "footer": "hamk-uas.github.io/mustiala-meteo · Hover or click to inspect",
        "pinned": " (pinned)",
        "tip_cum": "Cumulative: ",
        "tip_day": "Daily GDD: +",
        "tip_tmp": "Mean temp: ",
    },
    "fi": {
        "filename": "gdd_current_fi.svg",
        "title": "Mustiala — Tehoisa lämpösumma {year} (+{base} °C)",
        "subtitle": "Kertymä: {total} °Cd · {days} kasvupäivää · Σ max(0, Tka − {base} °C) · Päivitetty {updated} EET/EEST",
        "leg_cum": "Kertynyt lämpösumma (°Cd)",
        "leg_day": "Päivän lämpösumma (°Cd/pv)",
        "ax_cum": "Kertymä °Cd",
        "ax_day": "Päivä °Cd",
        "months": ["Tammi", "Helmi", "Maalis", "Huhti", "Touko", "Kesä", "Heinä", "Elo", "Syys", "Loka", "Marras", "Joulu"],
        "month_tip": "{month} {year}: +{gdd:.1f} °Cd (Kertymä: {cum:.1f} °Cd)",
        "footer": "hamk-uas.github.io/mustiala-meteo · Vie kursori päälle tai klikkaa",
        "pinned": " (kiinnitetty)",
        "tip_cum": "Kertymä: ",
        "tip_day": "Päivän GDD: +",
        "tip_tmp": "Keskilämpötila: ",
    },
    "sv": {
        "filename": "gdd_current_sv.svg",
        "title": "Mustiala — Temperatursumma {year} (+{base} °C)",
        "subtitle": "Totalt: {total} °Cd · {days} växtdagar · Σ max(0, Tmedel − {base} °C) · Uppdaterad {updated} EET/EEST",
        "leg_cum": "Ackumulerad GDD (°Cd)",
        "leg_day": "Daglig GDD (°Cd/dag)",
        "ax_cum": "Ackumulerad °Cd",
        "ax_day": "Daglig °Cd",
        "months": ["Jan", "Feb", "Mar", "Apr", "Maj", "Jun", "Jul", "Aug", "Sep", "Okt", "Nov", "Dec"],
        "month_tip": "{month} {year}: +{gdd:.1f} °Cd (Ackumulerad: {cum:.1f} °Cd)",
        "footer": "hamk-uas.github.io/mustiala-meteo · Hovra eller klicka för värden",
        "pinned": " (fäst)",
        "tip_cum": "Ackumulerad: ",
        "tip_day": "Daglig GDD: +",
        "tip_tmp": "Medeltemp: ",
    },
}


def generate_gdd_svg(
    series: dict[str, Any],
    *,
    updated_utc: datetime,
    lang: str = "en",
) -> str:
    """Render a compact, self-contained, interactive SVG of the yearly Cumulative GDD chart.

    - Supports lang="en", "fi", or "sv".
    - Works statically inside <img> / Markdown (clean axes, bars, curve, callout badge).
    - Works interactively when opened directly or embedded via <object>/<iframe>:
      CSS hover + native <title> tooltips + lightweight inline JS crosshair & floating tooltip.
    """
    tr = SVG_I18N.get(lang, SVG_I18N["en"])
    year = int(series["year"])
    base_c = float(series["base_c"])
    days_in_year = int(series["days_in_year"])
    daily = series["daily"]
    total_gdd = float(series["cumulative_gdd"])
    growing_days = int(series["growing_days"])

    w, h = 880, 340
    pl, pr, pt, pb = 64, 58, 72, 46
    pw = w - pl - pr
    ph = h - pt - pb

    max_cum = _nice_ceil(max([total_gdd, 200.0]), 200.0 if total_gdd <= 1800 else 500.0)
    max_day_raw = max((r["gdd_day"] for r in daily), default=10.0)
    max_day = _nice_ceil(max([max_day_raw, 10.0]), 5.0)

    def x_for_day(day_idx: int) -> float:
        if days_in_year <= 1:
            return float(pl)
        return pl + (day_idx / (days_in_year - 1)) * pw

    def y_for_cum(val: float) -> float:
        return pt + ph - (val / max_cum) * ph

    def y_for_day(val: float) -> float:
        return pt + ph - (val / max_day) * ph

    def fmt_num_int(val: float) -> str:
        s = f"{round(val):,}"
        return s.replace(",", " ") if lang in ("fi", "sv") else s

    # Month ticks (Jan..Dec)
    month_names = tr["months"]
    jan1 = date(year, 1, 1)
    month_svg_parts: list[str] = []
    for m_idx in range(12):
        d_m = date(year, m_idx + 1, 1)
        x_m = x_for_day((d_m - jan1).days)
        month_svg_parts.append(
            f'<line x1="{x_m:.1f}" y1="{pt}" x2="{x_m:.1f}" y2="{pt + ph}" class="grid-v"/>'
            f'<line x1="{x_m:.1f}" y1="{pt + ph}" x2="{x_m:.1f}" y2="{pt + ph + 5}" class="tick"/>'
            f'<text x="{x_m + 3:.1f}" y="{pt + ph + 18}" class="ax-lbl">{month_names[m_idx]}</text>'
        )

    # Horizontal gridlines + left/right Y ticks (5 intervals)
    y_grid_parts: list[str] = []
    n_ticks = 5
    for i in range(n_ticks + 1):
        frac = i / n_ticks
        y_pos = pt + ph - frac * ph
        cum_val = fmt_num_int(frac * max_cum)
        day_val = int(round(frac * max_day))
        y_grid_parts.append(
            f'<line x1="{pl}" y1="{y_pos:.1f}" x2="{pl + pw}" y2="{y_pos:.1f}" class="grid-h"/>'
            f'<text x="{pl - 8}" y="{y_pos + 3.5:.1f}" text-anchor="end" class="ax-lbl">{cum_val}</text>'
            f'<text x="{pl + pw + 8}" y="{y_pos + 3.5:.1f}" text-anchor="start" class="ax-lbl">{day_val}</text>'
        )

    # Daily GDD bars as a single compact <path> (keeps SVG ~29 KB instead of ~53 KB)
    bar_w = max(1.4, (pw / days_in_year) * 0.78)
    base_y = pt + ph
    bar_cmds: list[str] = []
    for r in daily:
        if r["gdd_day"] <= 0:
            continue
        bx = x_for_day(r["day_idx"])
        by = y_for_day(r["gdd_day"])
        bar_cmds.append(f"M{bx:.1f},{base_y}V{by:.1f}")
    bars_d = "".join(bar_cmds)

    # Monthly no-JS native <title> fallback bands (only 12 lightweight <rect>s)
    monthly_tips: list[str] = []
    for m_idx in range(12):
        m_start = (date(year, m_idx + 1, 1) - jan1).days
        m_end = (
            (date(year, m_idx + 2, 1) - jan1).days if m_idx < 11 else days_in_year
        )
        m_rows = [r for r in daily if m_start <= r["day_idx"] < m_end]
        if not m_rows:
            continue
        m_gdd = sum(r["gdd_day"] for r in m_rows)
        m_cum = m_rows[-1]["cum_gdd"]
        x0 = x_for_day(m_start)
        x1 = x_for_day(min(m_end - 1, days_in_year - 1))
        tip = html.escape(
            tr["month_tip"].format(month=month_names[m_idx], year=year, gdd=m_gdd, cum=m_cum)
        )
        monthly_tips.append(
            f'<rect class="m-hit" x="{x0:.1f}" y="{pt}" width="{max(1.0, x1 - x0):.1f}" height="{ph}">'
            f"<title>{tip}</title></rect>"
        )

    # Cumulative GDD curve + area path (break on gaps > 2 days)
    line_segments: list[str] = []
    area_segments: list[str] = []
    cur_pts: list[tuple[float, float]] = []
    prev_idx: int | None = None

    def flush_segment() -> None:
        if not cur_pts:
            return
        coords = " ".join(
            f"{'M' if i == 0 else 'L'}{px:.1f},{py:.1f}" for i, (px, py) in enumerate(cur_pts)
        )
        line_segments.append(coords)
        area_segments.append(
            f"M{cur_pts[0][0]:.1f},{base_y} "
            + " ".join(f"L{px:.1f},{py:.1f}" for px, py in cur_pts)
            + f" L{cur_pts[-1][0]:.1f},{base_y} Z"
        )
        cur_pts.clear()

    for r in daily:
        if prev_idx is not None and r["day_idx"] - prev_idx > 2:
            flush_segment()
        cur_pts.append((x_for_day(r["day_idx"]), y_for_cum(r["cum_gdd"])))
        prev_idx = r["day_idx"]
    flush_segment()

    line_d = " ".join(line_segments)
    area_d = " ".join(area_segments)

    total_str = fmt_num_int(total_gdd)

    # End-of-curve marker & static value label
    end_marker_svg = ""
    if daily:
        last = daily[-1]
        ex = x_for_day(last["day_idx"])
        ey = y_for_cum(last["cum_gdd"])
        label_x = ex - 8 if ex > pl + pw - 95 else ex + 8
        anchor = "end" if ex > pl + pw - 95 else "start"
        end_marker_svg = (
            f'<circle cx="{ex:.1f}" cy="{ey:.1f}" r="4" class="end-dot"/>'
            f'<text x="{label_x:.1f}" y="{max(pt + 14, ey - 8):.1f}" text-anchor="{anchor}" class="end-lbl">'
            f"{total_str} °Cd</text>"
        )

    # Compact data payload for interactive crosshair: [day_idx, temp_mean, gdd_day, cum_gdd]
    compact_data = [
        [r["day_idx"], r["temp_mean"], r["gdd_day"], r["cum_gdd"]] for r in daily
    ]
    data_json = json.dumps(compact_data, separators=(",", ":"))
    months_json = json.dumps(month_names, ensure_ascii=False, separators=(",", ":"))
    js_labels = json.dumps(
        {
            "p": tr["pinned"],
            "c": tr["tip_cum"],
            "d": tr["tip_day"],
            "t": tr["tip_tmp"],
        },
        ensure_ascii=False,
        separators=(",", ":"),
    )

    updated_local = updated_utc.astimezone(ZoneInfo(STATION_LOCATION["timezone"])).strftime(
        "%Y-%m-%d %H:%M"
    )
    title_text = tr["title"].format(year=year, base=f"{base_c:g}")
    subtitle_text = tr["subtitle"].format(
        total=total_str,
        days=growing_days,
        base=f"{base_c:g}",
        updated=updated_local,
    )

    return f'''<svg xmlns="http://www.w3.org/2000/svg" xml:lang="{lang}" viewBox="0 0 {w} {h}" width="{w}" height="{h}" role="img" aria-labelledby="gdd-title gdd-desc">
<title id="gdd-title">{html.escape(title_text)}</title>
<desc id="gdd-desc">{html.escape(subtitle_text)}</desc>
<style>
  svg {{ font-family: system-ui, -apple-system, "Segoe UI", Roboto, sans-serif; background: transparent; max-width: 100%; height: auto; color-scheme: light dark; }}
  .card {{ fill: #ffffff; stroke: #dde3ea; stroke-width: 1; }}
  .title {{ font-size: 16px; font-weight: 700; fill: #18222f; }}
  .sub {{ font-size: 11.5px; fill: #556575; }}
  .badge-bg {{ fill: #e6f4ec; stroke: #b7dfc7; stroke-width: 1; }}
  .badge-txt {{ font-size: 14px; font-weight: 700; fill: #15803d; }}
  .ax-lbl {{ font-size: 10.5px; fill: #64748b; }}
  .ax-title {{ font-size: 10.5px; font-weight: 600; fill: #475569; }}
  .grid-h {{ stroke: #e2e8f0; stroke-width: 0.8; }}
  .grid-v {{ stroke: #e2e8f0; stroke-width: 0.7; stroke-dasharray: 2,2; }}
  .tick {{ stroke: #94a3b8; stroke-width: 1; }}
  .axis {{ stroke: #cbd5e1; stroke-width: 1; }}
  .bars {{ fill: none; stroke: rgba(234, 88, 12, 0.5); stroke-width: {bar_w:.2f}; }}
  .area {{ fill: rgba(21, 128, 61, 0.13); }}
  .curve {{ fill: none; stroke: #15803d; stroke-width: 2.2; stroke-linejoin: round; stroke-linecap: round; }}
  .leg-curve {{ stroke: #15803d; stroke-width: 2.4; }}
  .leg-bar {{ fill: rgba(234, 88, 12, 0.55); }}
  .end-dot {{ fill: #15803d; stroke: #ffffff; stroke-width: 1.6; }}
  .end-lbl {{ font-size: 11.5px; font-weight: 700; fill: #15803d; }}
  .leg {{ font-size: 10.5px; fill: #475569; }}
  .m-hit {{ fill: transparent; pointer-events: all; cursor: crosshair; }}
  .m-hit:hover {{ fill: rgba(21, 128, 61, 0.03); }}
  .xhair {{ stroke: #334155; stroke-width: 1; stroke-dasharray: 3,3; pointer-events: none; }}
  .tip-box {{ fill: rgba(15, 23, 42, 0.94); stroke: rgba(148, 163, 184, 0.25); stroke-width: 0.8; rx: 6; ry: 6; }}
  .tip-h {{ font-size: 11px; font-weight: 700; fill: #f8fafc; }}
  .tip-r {{ font-size: 10.5px; fill: #cbd5e1; }}
  @media (prefers-color-scheme: dark) {{
    .card {{ fill: #1e293b; stroke: #334155; }}
    .title {{ fill: #f1f5f9; }}
    .sub, .ax-lbl, .leg {{ fill: #94a3b8; }}
    .ax-title {{ fill: #cbd5e1; }}
    .badge-bg {{ fill: rgba(52, 211, 153, 0.14); stroke: rgba(52, 211, 153, 0.35); }}
    .badge-txt, .end-lbl {{ fill: #34d399; }}
    .grid-h, .grid-v {{ stroke: #334155; }}
    .tick, .axis {{ stroke: #475569; }}
    .bars {{ stroke: rgba(251, 146, 60, 0.58); }}
    .leg-bar {{ fill: rgba(251, 146, 60, 0.65); }}
    .area {{ fill: rgba(52, 211, 153, 0.16); }}
    .curve, .leg-curve {{ stroke: #34d399; }}
    .end-dot {{ fill: #34d399; stroke: #1e293b; }}
    .m-hit:hover {{ fill: rgba(52, 211, 153, 0.06); }}
    .xhair {{ stroke: #cbd5e1; }}
    .tip-box {{ fill: rgba(2, 6, 23, 0.96); stroke: #475569; }}
  }}
</style>
<rect x="0.5" y="0.5" width="{w - 1}" height="{h - 1}" rx="12" class="card"/>
<text x="20" y="28" class="title">{html.escape(title_text)}</text>
<text x="20" y="46" class="sub">{html.escape(subtitle_text)}</text>
<rect x="{w - 134}" y="14" width="114" height="30" rx="15" class="badge-bg"/>
<text x="{w - 77}" y="34" text-anchor="middle" class="badge-txt">{total_str} °Cd</text>

<g class="legend" transform="translate({pl}, 60)">
  <line x1="0" y1="0" x2="14" y2="0" class="leg-curve"/>
  <text x="19" y="3.5" class="leg">{html.escape(tr["leg_cum"])}</text>
  <rect x="178" y="-5" width="11" height="10" rx="2" class="leg-bar"/>
  <text x="194" y="3.5" class="leg">{html.escape(tr["leg_day"])}</text>
</g>

<g id="grid">
  {"".join(y_grid_parts)}
  {"".join(month_svg_parts)}
  <line x1="{pl}" y1="{pt + ph}" x2="{pl + pw}" y2="{pt + ph}" class="axis"/>
</g>

<text x="16" y="{pt + ph / 2:.1f}" text-anchor="middle" transform="rotate(-90 16 {pt + ph / 2:.1f})" class="ax-title">{html.escape(tr["ax_cum"])}</text>
<text x="{w - 14}" y="{pt + ph / 2:.1f}" text-anchor="middle" transform="rotate(90 {w - 14} {pt + ph / 2:.1f})" class="ax-title">{html.escape(tr["ax_day"])}</text>

{f'<path class="bars" d="{bars_d}"/>' if bars_d else ''}
{f'<path class="area" d="{area_d}"/>' if area_d else ''}
{f'<path class="curve" d="{line_d}"/>' if line_d else ''}
{end_marker_svg}

<g id="hit-area">{"".join(monthly_tips)}</g>

<g id="hover-layer" display="none" style="pointer-events:none">
  <line id="xhair" x1="{pl}" y1="{pt}" x2="{pl}" y2="{pt + ph}" class="xhair"/>
  <circle id="xdot" cx="{pl}" cy="{pt + ph}" r="4.5" class="end-dot"/>
  <g id="tip" transform="translate({pl + 10}, {pt + 8})">
    <rect width="176" height="68" rx="6" ry="6" class="tip-box"/>
    <text id="tip-date" x="10" y="17" class="tip-h"></text>
    <text id="tip-cum" x="10" y="34" class="tip-r"></text>
    <text id="tip-day" x="10" y="48" class="tip-r"></text>
    <text id="tip-tmp" x="10" y="62" class="tip-r"></text>
  </g>
</g>

<text x="{w - 20}" y="{h - 8}" text-anchor="end" class="ax-lbl">{html.escape(tr["footer"])}</text>

<script><![CDATA[
(function(){{
  var D={data_json};
  if(!D.length)return;
  var Y={year},N={days_in_year},PL={pl},PT={pt},PW={pw},PH={ph},MC={max_cum};
  var M={months_json},L={js_labels};
  var svg=document.documentElement,hit=document.getElementById("hit-area");
  var hl=document.getElementById("hover-layer"),xh=document.getElementById("xhair");
  var xd=document.getElementById("xdot"),tip=document.getElementById("tip");
  var td=document.getElementById("tip-date"),tc=document.getElementById("tip-cum");
  var ty=document.getElementById("tip-day"),tt=document.getElementById("tip-tmp");
  var pinned=false;
  function fmtDate(idx){{var d=new Date(Date.UTC(Y,0,1+idx));return d.getUTCDate()+" "+M[d.getUTCMonth()]+" "+Y;}}
  function nearest(dayF){{
    var lo=0,hi=D.length-1;
    while(lo<hi){{var mid=(lo+hi)>>1;if(D[mid][0]<dayF)lo=mid+1;else hi=mid;}}
    if(lo>0&&Math.abs(D[lo-1][0]-dayF)<Math.abs(D[lo][0]-dayF))return D[lo-1];
    return D[lo];
  }}
  function show(e){{
    var b=svg.getBoundingClientRect();
    if(!b.width)return;
    var cx=(e.touches?e.touches[0].clientX:e.clientX);
    var sx=((cx-b.left)/b.width)*{w};
    var dayF=Math.max(0,Math.min(N-1,((sx-PL)/PW)*(N-1)));
    var r=nearest(dayF);
    var x=PL+(r[0]/(N-1))*PW,y=PT+PH-(r[3]/MC)*PH;
    xh.setAttribute("x1",x.toFixed(1));xh.setAttribute("x2",x.toFixed(1));
    xd.setAttribute("cx",x.toFixed(1));xd.setAttribute("cy",y.toFixed(1));
    td.textContent=fmtDate(r[0])+(pinned?L.p:"");
    tc.textContent=L.c+r[3].toFixed(1)+" °Cd";
    ty.textContent=L.d+r[2].toFixed(1)+" °Cd";
    tt.textContent=L.t+r[1].toFixed(1)+" °C";
    var tx=x+12;if(tx+178>PL+PW)tx=x-188;
    var tyPos=Math.max(PT+4,Math.min(PT+PH-72,y-34));
    tip.setAttribute("transform","translate("+tx.toFixed(1)+","+tyPos.toFixed(1)+")");
    hl.setAttribute("display","inline");
  }}
  hit.addEventListener("pointermove",function(e){{if(!pinned)show(e);}});
  hit.addEventListener("mousemove",function(e){{if(!pinned)show(e);}});
  hit.addEventListener("pointerleave",function(){{if(!pinned)hl.setAttribute("display","none");}});
  hit.addEventListener("mouseleave",function(){{if(!pinned)hl.setAttribute("display","none");}});
  hit.addEventListener("click",function(e){{pinned=!pinned;show(e);}});
}})();
]]></script>
</svg>
'''


def write_gdd_svg(data_dir: Path, updated_utc: datetime) -> dict[str, Path]:
    local_year = updated_utc.astimezone(ZoneInfo(STATION_LOCATION["timezone"])).year
    parquet_path = data_dir / f"hourly_{local_year}.parquet"
    if not parquet_path.exists():
        parquet_files = sorted(data_dir.glob("hourly_*.parquet"))
        if parquet_files:
            parquet_path = parquet_files[-1]
            try:
                local_year = int(parquet_path.stem.split("_", 1)[1])
            except (IndexError, ValueError):
                pass

    df = read_yearly_parquet(parquet_path) if parquet_path.exists() else empty_hourly_dataframe()
    series = compute_yearly_gdd_series(
        df,
        year=local_year,
        base_c=5.0,
        tz_name=STATION_LOCATION["timezone"],
    )
    written: dict[str, Path] = {}
    for lang, meta in SVG_I18N.items():
        svg_text = generate_gdd_svg(series, updated_utc=updated_utc, lang=lang)
        target = data_dir / meta["filename"]
        target.write_text(svg_text, encoding="utf-8")
        written[lang] = target
    return written


def compute_current_year_gdd(data_dir: Path, updated_utc: datetime) -> dict[str, Any]:
    local_year = updated_utc.astimezone(ZoneInfo(STATION_LOCATION["timezone"])).year
    parquet_path = data_dir / f"hourly_{local_year}.parquet"
    if not parquet_path.exists():
        # Fall back to latest available yearly Parquet if current year has no file yet
        parquet_files = sorted(data_dir.glob("hourly_*.parquet"))
        if not parquet_files:
            return compute_yearly_gdd(empty_hourly_dataframe(), year=local_year)
        parquet_path = parquet_files[-1]
        try:
            local_year = int(parquet_path.stem.split("_", 1)[1])
        except (IndexError, ValueError):
            pass

    df = read_yearly_parquet(parquet_path)
    return compute_yearly_gdd(
        df,
        year=local_year,
        base_c=5.0,
        tz_name=STATION_LOCATION["timezone"],
    )


def write_latest_json(
    data_dir: Path,
    current_snapshot: dict[str, Any],
    updated_utc: datetime,
) -> Path:
    recent_72h = load_recent_hours(data_dir, hours=72)
    gdd_ytd = compute_current_year_gdd(data_dir, updated_utc)
    payload = {
        "updated_utc": to_iso_utc(updated_utc),
        "current": current_snapshot,
        "derived": {
            "gdd_ytd": gdd_ytd,
        },
        "recent_72h": recent_72h,
    }
    target = data_dir / "latest.json"
    target.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return target


def write_manifest_json(data_dir: Path, updated_utc: datetime) -> Path:
    files_meta: list[dict[str, Any]] = []
    for path in sorted(data_dir.glob("hourly_*.parquet")):
        stem = path.stem
        try:
            year = int(stem.split("_", 1)[1])
        except (IndexError, ValueError):
            continue
        meta = pq.read_metadata(path)
        files_meta.append(
            {
                "year": year,
                "path": path.name,
                "rows": int(meta.num_rows),
                "bytes": int(path.stat().st_size),
            }
        )

    gdd_svg_by_lang = {
        lang: meta["filename"]
        for lang, meta in SVG_I18N.items()
        if (data_dir / meta["filename"]).exists()
    }
    payload = {
        "station_name": STATION_NAME,
        "location": STATION_LOCATION,
        "license_note": LICENSE_NOTE,
        "timestamp_convention": TIMESTAMP_CONVENTION,
        "units": UNITS_METADATA,
        "last_updated_utc": to_iso_utc(updated_utc),
        "gdd_svg": gdd_svg_by_lang.get("en"),
        "gdd_svg_by_lang": gdd_svg_by_lang,
        "files": files_meta,
    }
    target = data_dir / "manifest.json"
    target.write_text(json.dumps(payload, indent=2) + "\n", encoding="utf-8")
    return target


# ---------------------------------------------------------------------------
# Sync Orchestration
# ---------------------------------------------------------------------------
def compute_fetch_start(
    data_dir: Path,
    now_utc: datetime,
    *,
    backfill: bool = False,
    start_date: str | None = None,
    lookback_days: int = 7,
) -> datetime:
    if backfill:
        return ARCHIVE_START_UTC
    if start_date:
        parsed = datetime.fromisoformat(start_date.replace("Z", "+00:00"))
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)

    default_start = now_utc - timedelta(days=lookback_days)
    latest_ts = find_latest_archived_timestamp(data_dir)
    if latest_ts is None:
        return default_start
    return min(default_start, latest_ts - timedelta(hours=48))


def run_sync(
    *,
    access_token: str,
    data_dir: Path,
    backfill: bool = False,
    start_date: str | None = None,
    lookback_days: int = 7,
    session: requests.Session | None = None,
) -> dict[str, Any]:
    sess = session or requests.Session()
    now = utc_now()
    fetch_start = compute_fetch_start(
        data_dir,
        now,
        backfill=backfill,
        start_date=start_date,
        lookback_days=lookback_days,
    )

    print(
        f"Syncing Mustiala outdoor data from {to_iso_utc(fetch_start)} to {to_iso_utc(now)}...",
        file=sys.stderr,
    )

    current_snapshot = fetch_live_snapshot(access_token, session=sess)

    outdoor_data = fetch_module_hourly(
        access_token,
        device_id=MAIN_DEVICE_ID,
        module_id=OUTDOOR_MODULE_ID,
        types=["Temperature", "Humidity"],
        start_utc=fetch_start,
        end_utc=now,
        session=sess,
    )
    rain_data = fetch_module_hourly(
        access_token,
        device_id=MAIN_DEVICE_ID,
        module_id=RAIN_MODULE_ID,
        types=["sum_rain"],
        start_utc=fetch_start,
        end_utc=now,
        session=sess,
    )
    wind_data = fetch_module_hourly(
        access_token,
        device_id=MAIN_DEVICE_ID,
        module_id=WIND_MODULE_ID,
        types=["WindStrength", "WindAngle", "GustStrength", "GustAngle"],
        start_utc=fetch_start,
        end_utc=now,
        session=sess,
    )
    # Main device: ONLY Pressure (strictly no indoor Temperature/Humidity/CO2/Noise)
    pressure_data = fetch_module_hourly(
        access_token,
        device_id=MAIN_DEVICE_ID,
        module_id=None,
        types=["Pressure"],
        start_utc=fetch_start,
        end_utc=now,
        session=sess,
    )

    hourly_df = build_hourly_dataframe(outdoor_data, rain_data, wind_data, pressure_data)
    updated_years = merge_into_yearly_parquets(hourly_df, data_dir, replace_all=backfill)
    write_latest_json(data_dir, current_snapshot, now)
    write_gdd_svg(data_dir, now)
    write_manifest_json(data_dir, now)

    summary = {
        "updated_utc": to_iso_utc(now),
        "fetched_rows": len(hourly_df),
        "updated_years": updated_years,
    }
    print(f"Sync complete: {json.dumps(summary)}", file=sys.stderr)
    return summary


# ---------------------------------------------------------------------------
# CLI Entrypoint
# ---------------------------------------------------------------------------
def build_arg_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Mustiala Netatmo outdoor weather archive sync & OAuth2 refresh tool."
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--refresh-only",
        action="store_true",
        help="Refresh OAuth2 token only (writes masked outputs to GITHUB_OUTPUT if set).",
    )
    mode.add_argument(
        "--sync",
        action="store_true",
        help="Fetch outdoor weather data using NETATMO_ACCESS_TOKEN and update Parquet/JSON.",
    )
    parser.add_argument(
        "--output-json",
        action="store_true",
        help="With --refresh-only, print token JSON to stdout (local debugging only).",
    )
    parser.add_argument(
        "--data-dir",
        type=Path,
        default=Path("data"),
        help="Directory for Parquet and JSON output files (default: data).",
    )
    parser.add_argument(
        "--backfill",
        action="store_true",
        help="Rebuild archive from 2024-04-26T00:00:00Z to now.",
    )
    parser.add_argument(
        "--start-date",
        type=str,
        default=None,
        help="Optional ISO-8601 UTC start date override (e.g. 2026-01-01T00:00:00Z).",
    )
    parser.add_argument(
        "--lookback-days",
        type=int,
        default=7,
        help="Default lookback window in days for incremental runs (default: 7).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    parser = build_arg_parser()
    args = parser.parse_args(argv)

    if args.refresh_only:
        run_refresh_only(output_json=args.output_json)
        return 0

    access_token = os.environ.get("NETATMO_ACCESS_TOKEN", "").strip()
    if not access_token:
        raise RuntimeError(
            "NETATMO_ACCESS_TOKEN environment variable is required for --sync."
        )

    run_sync(
        access_token=access_token,
        data_dir=args.data_dir,
        backfill=args.backfill,
        start_date=args.start_date,
        lookback_days=args.lookback_days,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
