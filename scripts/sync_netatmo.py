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
import json
import math
import os
import sys
import time
from datetime import datetime, timedelta, timezone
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


def compute_yearly_gdd(
    df: pd.DataFrame,
    *,
    year: int,
    base_c: float = 5.0,
    tz_name: str = "Europe/Helsinki",
) -> dict[str, Any]:
    """Compute cumulative Growing Degree Days (Finnish tehoisa lämpösumma, base +5 °C).

    Groups hourly outdoor temperatures by local calendar date in `tz_name`, computes
    daily mean temperature T_mean, and sums max(0, T_mean - base_c).
    """
    if df.empty or "temp_c" not in df.columns:
        return {
            "year": year,
            "base_c": base_c,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
        }

    valid = df.dropna(subset=["timestamp_utc", "temp_c"]).copy()
    if valid.empty:
        return {
            "year": year,
            "base_c": base_c,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
        }

    local_ts = valid["timestamp_utc"].dt.tz_convert(ZoneInfo(tz_name))
    valid = valid.loc[local_ts.dt.year == year].copy()
    if valid.empty:
        return {
            "year": year,
            "base_c": base_c,
            "cumulative_gdd": 0.0,
            "growing_days": 0,
            "days_with_data": 0,
            "last_date": None,
        }

    valid["local_date"] = local_ts.loc[valid.index].dt.date
    daily_mean = valid.groupby("local_date")["temp_c"].mean()
    daily_gdd = (daily_mean - base_c).clip(lower=0.0)

    return {
        "year": year,
        "base_c": base_c,
        "cumulative_gdd": round(float(daily_gdd.sum()), 1),
        "growing_days": int((daily_gdd > 0.0).sum()),
        "days_with_data": int(len(daily_mean)),
        "last_date": max(daily_mean.index).isoformat(),
    }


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

    payload = {
        "station_name": STATION_NAME,
        "location": STATION_LOCATION,
        "license_note": LICENSE_NOTE,
        "timestamp_convention": TIMESTAMP_CONVENTION,
        "units": UNITS_METADATA,
        "last_updated_utc": to_iso_utc(updated_utc),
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
