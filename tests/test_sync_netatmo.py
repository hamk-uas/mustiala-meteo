"""Unit tests for scripts/sync_netatmo.py."""

from __future__ import annotations

import json
import math
import sys
import xml.etree.ElementTree as ET
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent / "scripts"))
import sync_netatmo as sn  # noqa: E402


# ---------------------------------------------------------------------------
# Timestamp alignment & cleanup rules
# ---------------------------------------------------------------------------
def test_align_hour_ending_utc():
    # Netatmo 1hour midpoint 10:30:00Z covering [10:00, 11:00) -> 11:00:00Z
    midpoint = datetime(2025, 6, 15, 10, 30, 0, tzinfo=timezone.utc)
    aligned = sn.align_hour_ending_utc(int(midpoint.timestamp()))
    assert aligned == datetime(2025, 6, 15, 11, 0, 0, tzinfo=timezone.utc)

    # Midnight rollover: 23:30:00Z -> next day 00:00:00Z
    late = datetime(2025, 12, 31, 23, 30, 0, tzinfo=timezone.utc)
    aligned_late = sn.align_hour_ending_utc(int(late.timestamp()))
    assert aligned_late == datetime(2026, 1, 1, 0, 0, 0, tzinfo=timezone.utc)


def test_parse_measure_body_empty_list_outage():
    # Netatmo returns `body: []` during sensor/station outages
    assert sn.parse_measure_body([], ["Temperature", "Humidity"]) == {}
    assert sn.parse_measure_body(None, ["Pressure"]) == {}


def test_wind_angle_sentinel_and_speed_conversion():
    ts_mid = int(datetime(2025, 5, 1, 12, 30, 0, tzinfo=timezone.utc).timestamp())
    expected_ts = datetime(2025, 5, 1, 13, 0, 0, tzinfo=timezone.utc)

    wind_raw = sn.parse_measure_body(
        {str(ts_mid): [18.0, -1, 36.0, 225]},
        ["WindStrength", "WindAngle", "GustStrength", "GustAngle"],
    )
    df = sn.build_hourly_dataframe({}, {}, wind_raw, {})

    assert len(df) == 1
    assert df["timestamp_utc"].iloc[0] == pd.Timestamp(expected_ts)
    assert math.isclose(float(df["wind_ms"].iloc[0]), 5.0, rel_tol=1e-5)
    assert math.isclose(float(df["gust_ms"].iloc[0]), 10.0, rel_tol=1e-5)
    assert pd.isna(df["wind_angle_deg"].iloc[0])
    assert math.isclose(float(df["gust_angle_deg"].iloc[0]), 225.0, rel_tol=1e-5)


# ---------------------------------------------------------------------------
# Strict exclusion of indoor NAMain data
# ---------------------------------------------------------------------------
def test_parse_live_snapshot_excludes_indoor_data():
    stations_payload = {
        "body": {
            "devices": [
                {
                    "_id": sn.MAIN_DEVICE_ID,
                    "home_name": "Secret Coffee Room Home",
                    "wifi_status": 42,
                    "dashboard_data": {
                        "time_utc": 1750000000,
                        "Temperature": 23.4,   # INDOOR — must NOT leak
                        "Humidity": 45,        # INDOOR — must NOT leak
                        "CO2": 820,            # INDOOR — must NOT leak
                        "Noise": 55,           # INDOOR — must NOT leak
                        "Pressure": 1013.2,    # ONLY allowed NAMain field
                    },
                    "modules": [
                        {
                            "_id": sn.OUTDOOR_MODULE_ID,
                            "battery_percent": 88,
                            "dashboard_data": {
                                "time_utc": 1750000100,
                                "Temperature": 14.5,
                                "Humidity": 72,
                            },
                        },
                        {
                            "_id": sn.RAIN_MODULE_ID,
                            "battery_percent": 91,
                            "dashboard_data": {
                                "time_utc": 1750000050,
                                "Rain": 0.2,
                                "sum_rain_1": 0.8,
                                "sum_rain_24": 4.6,
                            },
                        },
                        {
                            "_id": sn.WIND_MODULE_ID,
                            "battery_percent": 77,
                            "dashboard_data": {
                                "time_utc": 1750000080,
                                "WindStrength": 10.8,
                                "GustStrength": 21.6,
                                "WindAngle": -1,
                                "GustAngle": 180,
                            },
                        },
                    ],
                }
            ]
        }
    }

    snap = sn.parse_live_snapshot(stations_payload)

    assert snap["temp_c"] == 14.5
    assert snap["humidity_pct"] == 72.0
    assert snap["pressure_hpa"] == 1013.2
    assert snap["rain_live_mm"] == 0.2
    assert snap["rain_60min_mm"] == 0.8
    assert snap["rain_24h_mm"] == 4.6
    assert snap["wind_ms"] == 3.0
    assert snap["gust_ms"] == 6.0
    assert snap["wind_angle_deg"] is None
    assert snap["gust_angle_deg"] == 180.0
    assert snap["battery_percent"] == {"outdoor": 88, "rain": 91, "wind": 77}

    # Ensure no indoor keys or values leaked
    serialized = json.dumps(snap)
    for forbidden in ("CO2", "Noise", "wifi", "Coffee", "23.4", "820"):
        assert forbidden not in serialized


# ---------------------------------------------------------------------------
# Incremental merge, deduplication, yearly partitioning & Parquet schema
# ---------------------------------------------------------------------------
def test_incremental_merge_and_yearly_parquet_schema(tmp_path: Path):
    df_initial = sn.normalize_hourly_dataframe(
        pd.DataFrame(
            [
                {
                    "timestamp_utc": datetime(2024, 12, 31, 23, 0, tzinfo=timezone.utc),
                    "temp_c": -3.5,
                    "humidity_pct": 85.0,
                    "rain_mm": 0.0,
                    "wind_ms": 2.1,
                    "gust_ms": 4.2,
                    "wind_angle_deg": 90.0,
                    "gust_angle_deg": 95.0,
                    "pressure_hpa": 1005.0,
                },
                {
                    "timestamp_utc": datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc),
                    "temp_c": -4.0,  # will be overwritten by incremental update
                    "humidity_pct": 86.0,
                    "rain_mm": 0.1,
                    "wind_ms": 2.0,
                    "gust_ms": 3.5,
                    "wind_angle_deg": 100.0,
                    "gust_angle_deg": 110.0,
                    "pressure_hpa": 1004.5,
                },
            ]
        )
    )

    years = sn.merge_into_yearly_parquets(df_initial, tmp_path)
    assert years == [2024, 2025]
    assert (tmp_path / "hourly_2024.parquet").exists()
    assert (tmp_path / "hourly_2025.parquet").exists()

    # Incremental update overlaps 2025-01-01T00:00Z and adds 2025-01-01T01:00Z
    df_update = sn.normalize_hourly_dataframe(
        pd.DataFrame(
            [
                {
                    "timestamp_utc": datetime(2025, 1, 1, 0, 0, tzinfo=timezone.utc),
                    "temp_c": -3.8,  # updated value
                    "humidity_pct": 87.0,
                    "rain_mm": 0.2,
                    "wind_ms": 2.5,
                    "gust_ms": 4.0,
                    "wind_angle_deg": 105.0,
                    "gust_angle_deg": 115.0,
                    "pressure_hpa": 1004.2,
                },
                {
                    "timestamp_utc": datetime(2025, 1, 1, 1, 0, tzinfo=timezone.utc),
                    "temp_c": -4.2,
                    "humidity_pct": 88.0,
                    "rain_mm": 0.0,
                    "wind_ms": 1.8,
                    "gust_ms": 3.1,
                    "wind_angle_deg": math.nan,
                    "gust_angle_deg": math.nan,
                    "pressure_hpa": 1004.0,
                },
            ]
        )
    )
    updated_years = sn.merge_into_yearly_parquets(df_update, tmp_path)
    assert updated_years == [2025]

    # Verify exact Arrow schema & Zstd compression
    pf = pq.ParquetFile(tmp_path / "hourly_2025.parquet")
    assert pf.metadata.row_group(0).column(0).compression == "ZSTD"
    table = pf.read()
    assert table.schema.equals(sn.PARQUET_SCHEMA, check_metadata=False)
    assert table.schema.field("timestamp_utc").type == pa.timestamp("ms", tz="UTC")
    for col in sn.FLOAT_COLUMNS:
        assert table.schema.field(col).type == pa.float32()

    df_2025 = table.to_pandas()
    assert len(df_2025) == 2
    assert math.isclose(float(df_2025["temp_c"].iloc[0]), -3.8, rel_tol=1e-5)
    assert math.isclose(float(df_2025["temp_c"].iloc[1]), -4.2, rel_tol=1e-5)

    # Verify recent_72h spans the year boundary (2024 + 2025)
    recent = sn.load_recent_hours(tmp_path, hours=72)
    assert len(recent) == 3
    assert recent[0]["timestamp_utc"] == "2024-12-31T23:00:00Z"
    assert recent[-1]["timestamp_utc"] == "2025-01-01T01:00:00Z"
    assert recent[-1]["wind_angle_deg"] is None


# ---------------------------------------------------------------------------
# OAuth2 token refresh & end-to-end mocked sync
# ---------------------------------------------------------------------------
def test_refresh_oauth_token_invalid_grant():
    mock_session = MagicMock()
    mock_resp = MagicMock()
    mock_resp.status_code = 400
    mock_resp.json.return_value = {"error": "invalid_grant"}
    mock_session.request.return_value = mock_resp

    with pytest.raises(RuntimeError, match="invalid_grant"):
        sn.refresh_oauth_token("cid", "csec", "bad_token", session=mock_session)


def test_run_sync_never_requests_indoor_fields(tmp_path: Path):
    """Verify run_sync only asks NAMain for Pressure and writes Parquet + JSON."""
    mock_session = MagicMock()
    recorded_measure_calls: list[dict] = []

    def fake_request(method, url, **kwargs):
        resp = MagicMock()
        resp.status_code = 200
        resp.headers = {}
        resp.raise_for_status.return_value = None
        if url == sn.NETATMO_STATIONS_URL:
            resp.json.return_value = {
                "body": {
                    "devices": [
                        {
                            "_id": sn.MAIN_DEVICE_ID,
                            "dashboard_data": {"time_utc": 1750000000, "Pressure": 1012.0, "CO2": 999},
                            "modules": [
                                {
                                    "_id": sn.OUTDOOR_MODULE_ID,
                                    "battery_percent": 90,
                                    "dashboard_data": {"time_utc": 1750000000, "Temperature": 15.0, "Humidity": 65},
                                }
                            ],
                        }
                    ]
                }
            }
        elif url == sn.NETATMO_MEASURE_URL:
            params = kwargs.get("params", {})
            recorded_measure_calls.append(params)
            ts = str(int(datetime(2026, 6, 1, 10, 30, tzinfo=timezone.utc).timestamp()))
            if params.get("module_id") is None:
                resp.json.return_value = {"body": {ts: [1012.5]}}
            elif params.get("module_id") == sn.OUTDOOR_MODULE_ID:
                resp.json.return_value = {"body": {ts: [16.2, 60]}}
            elif params.get("module_id") == sn.RAIN_MODULE_ID:
                resp.json.return_value = {"body": []}  # simulate empty outage response
            else:
                resp.json.return_value = {"body": {ts: [14.4, -1, 25.2, 190]}}
        return resp

    mock_session.request.side_effect = fake_request

    summary = sn.run_sync(
        access_token="dummy_access_token",
        data_dir=tmp_path,
        start_date="2026-06-01T00:00:00Z",
        session=mock_session,
    )

    assert summary["fetched_rows"] == 1
    assert summary["updated_years"] == [2026]

    # Verify NAMain getmeasure only ever requested Pressure
    main_calls = [c for c in recorded_measure_calls if c.get("module_id") is None]
    assert len(main_calls) >= 1
    for call in main_calls:
        assert call["type"] == "Pressure"

    # Verify outputs
    manifest = json.loads((tmp_path / "manifest.json").read_text(encoding="utf-8"))
    latest = json.loads((tmp_path / "latest.json").read_text(encoding="utf-8"))
    assert manifest["station_name"] == "Mustiala"
    assert len(manifest["files"]) == 1
    assert manifest["files"][0]["path"] == "hourly_2026.parquet"
    assert manifest["files"][0]["rows"] == 1
    assert latest["current"]["pressure_hpa"] == 1012.0
    assert "CO2" not in json.dumps(latest)
    assert len(latest["recent_72h"]) == 1
    assert latest["recent_72h"][0]["timestamp_utc"] == "2026-06-01T11:00:00Z"
    assert latest["derived"]["gdd_ytd"]["year"] == 2026
    assert math.isclose(latest["derived"]["gdd_ytd"]["cumulative_gdd"], 11.2, abs_tol=0.1)
    assert (tmp_path / "gdd_current.svg").exists()
    assert (tmp_path / "gdd_current_fi.svg").exists()
    assert (tmp_path / "gdd_current_sv.svg").exists()
    assert manifest["gdd_svg"] == "gdd_current.svg"
    assert manifest["gdd_svg_by_lang"] == {
        "en": "gdd_current.svg",
        "fi": "gdd_current_fi.svg",
        "sv": "gdd_current_sv.svg",
    }


def test_generate_gdd_svg_valid_and_compact(tmp_path: Path):
    # Simulate a full 365-day year to verify XML validity, translations, interactivity, and compact size
    rows = []
    start = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    for d in range(365):
        temp = 5.0 + 15.0 * math.sin((d - 90) / 365.0 * 2 * math.pi)
        rows.append({"timestamp_utc": start + timedelta(days=d), "temp_c": temp})

    df = sn.normalize_hourly_dataframe(pd.DataFrame(rows))
    sn.merge_into_yearly_parquets(df, tmp_path, replace_all=True)

    written = sn.write_gdd_svg(tmp_path, datetime(2026, 12, 3, 10, 0, tzinfo=timezone.utc))
    assert set(written.keys()) == {"en", "fi", "sv"}

    expected_titles = {
        "en": "Cumulative GDD 2026",
        "fi": "Tehoisa lämpösumma 2026",
        "sv": "Temperatursumma 2026",
    }
    for lang, svg_path in written.items():
        svg_text = svg_path.read_text(encoding="utf-8")
        root = ET.fromstring(svg_text)
        assert root.tag.endswith("svg")
        assert expected_titles[lang] in svg_text
        assert "prefers-color-scheme: dark" in svg_text
        assert "hit-area" in svg_text
        assert "pointermove" in svg_text
        # Compact size check (< 35 KB uncompressed for a full 365-day year)
        assert len(svg_text.encode("utf-8")) < 35_000


def test_compute_yearly_gdd_base5():
    df = sn.normalize_hourly_dataframe(
        pd.DataFrame(
            [
                # Day 1 (May 1): mean = 4.0°C -> 0.0 GDD
                {"timestamp_utc": datetime(2026, 5, 1, 6, 0, tzinfo=timezone.utc), "temp_c": 2.0},
                {"timestamp_utc": datetime(2026, 5, 1, 12, 0, tzinfo=timezone.utc), "temp_c": 6.0},
                # Day 2 (May 2): mean = 10.0°C -> 5.0 GDD
                {"timestamp_utc": datetime(2026, 5, 2, 6, 0, tzinfo=timezone.utc), "temp_c": 8.0},
                {"timestamp_utc": datetime(2026, 5, 2, 12, 0, tzinfo=timezone.utc), "temp_c": 12.0},
                # Day 3 (May 3): mean = 15.5°C -> 10.5 GDD
                {"timestamp_utc": datetime(2026, 5, 3, 10, 0, tzinfo=timezone.utc), "temp_c": 15.5},
            ]
        )
    )
    gdd = sn.compute_yearly_gdd(df, year=2026, base_c=5.0)
    assert gdd["year"] == 2026
    assert gdd["base_c"] == 5.0
    assert gdd["cumulative_gdd"] == 15.5
    assert gdd["growing_days"] == 2
    assert gdd["days_with_data"] == 3
    assert gdd["last_date"] == "2026-05-03"
