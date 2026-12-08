"""Bronze ingestion from public Open-Meteo ERA5 Archive & European Air Quality APIs.

Writes immutable, date- and country-partitioned JSONL files under:
    <bronze_dir>/dt=YYYY-MM-DD/country=XX/<city_id>.jsonl
"""

from __future__ import annotations

import json
import time
import urllib.parse
import urllib.request
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from lakehouse.regions import EU_REGIONS, EuRegion

WEATHER_API = "https://archive-api.open-meteo.com/v1/archive"
AIR_QUALITY_API = "https://air-quality-api.open-meteo.com/v1/air-quality"

WEATHER_VARS = (
    "temperature_2m,relative_humidity_2m,precipitation,wind_speed_10m,shortwave_radiation"
)
AQ_VARS = "pm2_5,pm10,nitrogen_dioxide,ozone,european_aqi"


def _fetch_json(base_url: str, params: dict[str, Any], timeout: int = 30) -> dict[str, Any]:
    qs = urllib.parse.urlencode(params)
    url = f"{base_url}?{qs}"
    req = urllib.request.Request(url, headers={"User-Agent": "zephyr-lakehouse/0.1"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def fetch_city_window(region: EuRegion, start_date: str, end_date: str) -> list[dict[str, Any]]:
    """Fetch joined hourly weather + air-quality records for one European region."""
    common = {
        "latitude": region.latitude,
        "longitude": region.longitude,
        "start_date": start_date,
        "end_date": end_date,
        "timezone": "UTC",
    }
    weather = _fetch_json(WEATHER_API, {**common, "hourly": WEATHER_VARS})
    aq = _fetch_json(AIR_QUALITY_API, {**common, "hourly": AQ_VARS})

    w_h = weather.get("hourly", {})
    aq_h = aq.get("hourly", {})
    times: list[str] = w_h.get("time", [])

    aq_by_time: dict[str, int] = {ts: idx for idx, ts in enumerate(aq_h.get("time", []))}
    ingested_at = datetime.now(UTC).isoformat()

    rows: list[dict[str, Any]] = []
    for i, ts in enumerate(times):
        aq_i = aq_by_time.get(ts)

        def _val(src: dict[str, list[Any]], key: str, idx: int | None) -> float | None:
            if idx is None:
                return None
            arr = src.get(key)
            if not arr or idx >= len(arr) or arr[idx] is None:
                return None
            return float(arr[idx])

        rows.append(
            {
                "city_id": region.city_id,
                "country_code": region.country_code,
                "nuts2_code": region.nuts2_code,
                "observed_at_utc": f"{ts}:00Z" if len(ts) == 16 else ts,
                "dt": ts[:10],
                "temperature_c": _val(w_h, "temperature_2m", i),
                "relative_humidity_pct": _val(w_h, "relative_humidity_2m", i),
                "precipitation_mm": _val(w_h, "precipitation", i),
                "wind_speed_kmh": _val(w_h, "wind_speed_10m", i),
                "shortwave_radiation_wm2": _val(w_h, "shortwave_radiation", i),
                "pm2_5_ugm3": _val(aq_h, "pm2_5", aq_i),
                "pm10_ugm3": _val(aq_h, "pm10", aq_i),
                "no2_ugm3": _val(aq_h, "nitrogen_dioxide", aq_i),
                "ozone_ugm3": _val(aq_h, "ozone", aq_i),
                "european_aqi": _val(aq_h, "european_aqi", aq_i),
                "ingested_at_utc": ingested_at,
            }
        )
    return rows


def ingest_bronze_range(
    start_date: str,
    end_date: str,
    bronze_dir: Path,
    regions: tuple[EuRegion, ...] = EU_REGIONS,
    sleep_s: float = 0.25,
) -> dict[str, Any]:
    """Fetch real Open-Meteo Bronze partitions idempotently for all regions."""
    bronze_dir.mkdir(parents=True, exist_ok=True)
    total_rows = 0
    partitions_written: set[str] = set()

    for region in regions:
        rows = fetch_city_window(region, start_date=start_date, end_date=end_date)
        by_dt: dict[str, list[dict[str, Any]]] = {}
        for r in rows:
            by_dt.setdefault(r["dt"], []).append(r)

        for dt, dt_rows in sorted(by_dt.items()):
            part_dir = bronze_dir / f"dt={dt}" / f"country={region.country_code}"
            part_dir.mkdir(parents=True, exist_ok=True)
            out_path = part_dir / f"{region.city_id}.jsonl"
            with out_path.open("w", encoding="utf-8") as fh:
                for rec in dt_rows:
                    fh.write(json.dumps(rec) + "\n")
            partitions_written.add(f"dt={dt}/country={region.country_code}")
            total_rows += len(dt_rows)
        if sleep_s > 0:
            time.sleep(sleep_s)

    manifest = {
        "source": "Open-Meteo ERA5 Archive & European Air Quality API",
        "start_date": start_date,
        "end_date": end_date,
        "regions_count": len(regions),
        "partitions_written": len(partitions_written),
        "bronze_rows": total_rows,
        "generated_at_utc": datetime.now(UTC).isoformat(),
    }
    (bronze_dir / "_manifest.json").write_text(json.dumps(manifest, indent=2), encoding="utf-8")
    return manifest
