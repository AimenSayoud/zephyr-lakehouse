"""Run the full REAL zephyr-lakehouse medallion pipeline and generate CSV/JSON results + matplotlib figures.

1. Ingests real 14-day Open-Meteo ERA5 Weather & EU Air Quality data (2025-07-01..2025-07-14) for 12 EU cities.
2. Runs real PySpark Bronze -> Silver deduplication, validation & quarantine split.
3. Runs real `dbt build` (seeds + Star Schema Gold marts + all dbt data-contract tests) on DuckDB.
4. Exports real Gold CSVs, quality report JSON, site workbench JSON, and 3 publication-grade PNG figures.
"""

from __future__ import annotations

import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import duckdb
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from lakehouse.bronze_ingest import ingest_bronze_range
from lakehouse.silver_transform import run_silver_transform

START_DATE = "2025-07-01"
END_DATE = "2025-07-14"


def render_figures(
    gold_df: pd.DataFrame,
    alerts_df: pd.DataFrame,
    report: dict,
    fig_dir: Path,
    ss_dir: Path,
    docs_dir: Path,
) -> None:
    plt.rcParams.update({
        "font.family": "DejaVu Sans",
        "axes.edgecolor": "#cbd5e1",
        "axes.linewidth": 0.9,
        "figure.facecolor": "#ffffff",
        "axes.facecolor": "#ffffff",
    })

    # 1. Heatmap: 12 EU Cities x 14 Days Daily Max Temperature (July 2025 Heatwave)
    pivot = gold_df.pivot(index="city_name", columns="date_key", values="temp_max_c")
    # Sort cities by peak temperature descending
    pivot = pivot.loc[pivot.max(axis=1).sort_values(ascending=False).index]
    dates = [str(c)[5:] for c in pivot.columns]

    fig, ax = plt.subplots(figsize=(11.5, 5.4), dpi=160)
    im = ax.imshow(pivot.values, aspect="auto", cmap="YlOrRd", vmin=16, vmax=40)
    ax.set_yticks(range(len(pivot.index)))
    ax.set_yticklabels(pivot.index, fontsize=9.5, fontweight="bold", color="#0f172a")
    ax.set_xticks(range(len(dates)))
    ax.set_xticklabels(dates, fontsize=8.5, color="#334155")
    ax.set_title(
        "Real July 2025 European Heatwave — Daily Max Temperature (°C) Across 12 NUTS-2 Hubs\n"
        "Source: Open-Meteo ERA5 Archive -> PySpark Silver -> dbt Gold Star Schema (fct_eu_climate_daily)",
        fontsize=11,
        fontweight="bold",
        color="#0f172a",
        pad=12,
    )
    for r in range(pivot.shape[0]):
        for c in range(pivot.shape[1]):
            val = pivot.values[r, c]
            txt_color = "#ffffff" if val >= 31.5 else "#0f172a"
            ax.text(c, r, f"{val:.1f}", ha="center", va="center", fontsize=7.5, color=txt_color, fontweight="bold")
    cbar = fig.colorbar(im, ax=ax, pad=0.02, shrink=0.9)
    cbar.set_label("Daily Max Temp (°C)", fontsize=9)
    fig.tight_layout()
    p1 = fig_dir / "eu_climate_heatmap.png"
    fig.savefig(p1, dpi=160)
    plt.close(fig)

    # 2. Dual-Panel City Comparison: Peak Temp vs Mean PM2.5 & EU AQI
    city_agg = (
        gold_df.groupby(["city_name", "country_code"], as_index=False)
        .agg(
            temp_max_peak=("temp_max_c", "max"),
            temp_mean=("temp_mean_c", "mean"),
            pm25_mean=("pm2_5_mean_ugm3", "mean"),
            aqi_max=("european_aqi_max", "max"),
        )
        .sort_values("temp_max_peak", ascending=True)
    )
    labels = [f"{r.city_name} ({r.country_code})" for r in city_agg.itertuples()]
    y = np.arange(len(labels))

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.5, 5.2), dpi=160, sharey=True)
    colors_t = ["#dc2626" if v >= 32 else "#d97706" if v >= 28 else "#0284c7" for v in city_agg["temp_max_peak"]]
    ax1.barh(y, city_agg["temp_max_peak"], color=colors_t, height=0.62)
    ax1.axvline(32.0, color="#991b1b", linestyle="--", linewidth=1, label="Extreme Heat (32°C)")
    ax1.set_yticks(y)
    ax1.set_yticklabels(labels, fontsize=9, fontweight="bold", color="#0f172a")
    ax1.set_xlabel("Peak Daily Max Temp (°C)", fontsize=9.5)
    ax1.set_title("Peak Thermal Stress (Jul 1–14, 2025)", fontsize=10.5, fontweight="bold")
    ax1.grid(axis="x", alpha=0.3)
    ax1.legend(loc="lower right", fontsize=8)
    for idx, v in enumerate(city_agg["temp_max_peak"]):
        ax1.text(v + 0.4, idx, f"{v:.1f}°C", va="center", fontsize=8, color="#1e293b")
    ax1.set_xlim(0, max(42, float(city_agg["temp_max_peak"].max()) + 5))

    colors_a = ["#b45309" if v >= 15 else "#0d9488" for v in city_agg["pm25_mean"]]
    ax2.barh(y, city_agg["pm25_mean"], color=colors_a, height=0.62)
    ax2.axvline(15.0, color="#9a3412", linestyle="--", linewidth=1, label="WHO 24h PM2.5 Guideline (15 µg/m³)")
    ax2.set_xlabel("14-Day Mean PM2.5 (µg/m³)", fontsize=9.5)
    ax2.set_title("Fine Particulate Air Quality (PM2.5)", fontsize=10.5, fontweight="bold")
    ax2.grid(axis="x", alpha=0.3)
    ax2.legend(loc="lower right", fontsize=8)
    for idx, v in enumerate(city_agg["pm25_mean"]):
        ax2.text(v + 0.25, idx, f"{v:.1f}", va="center", fontsize=8, color="#1e293b")
    ax2.set_xlim(0, max(20, float(city_agg["pm25_mean"].max()) + 4))

    fig.suptitle(
        "European Metropolitan Climate & Air-Quality Profile — zephyr-lakehouse Gold Marts",
        fontsize=11.5,
        fontweight="bold",
        y=0.98,
    )
    fig.tight_layout(rect=[0, 0, 1, 0.94])
    p2 = fig_dir / "eu_aqi_vs_temp.png"
    fig.savefig(p2, dpi=160)
    plt.close(fig)

    # 3. Medallion Row Flow & Alert Breakdown
    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(11.2, 4.4), dpi=160)
    stages = ["Bronze\n(Hourly Raw)", "Silver\n(PySpark Clean)", "Gold Fact\n(City-Days)", "Gold Alerts\n(Advisories)"]
    counts = [
        report["bronze"]["bronze_rows"],
        report["silver"]["silver_rows_written"],
        report["gold"]["fct_eu_climate_daily_rows"],
        report["gold"]["mart_heat_pollution_alerts_rows"],
    ]
    bars = ax1.bar(stages, counts, color=["#64748b", "#0284c7", "#0d9488", "#ea580c"], width=0.56)
    ax1.set_yscale("log")
    ax1.set_ylabel("Record Count (log scale)", fontsize=9.5)
    ax1.set_title("Medallion Lakehouse Volume Flow", fontsize=10.5, fontweight="bold")
    ax1.grid(axis="y", alpha=0.3)
    for b, val in zip(bars, counts, strict=True):
        ax1.text(b.get_x() + b.get_width() / 2, val * 1.18, f"{val:,}", ha="center", va="bottom", fontsize=9, fontweight="bold")
    ax1.set_ylim(10, max(counts) * 3.5)

    sev_counts = alerts_df["alert_severity"].value_counts()
    ax2.barh(sev_counts.index.tolist(), sev_counts.values.tolist(), color=["#dc2626", "#ea580c", "#d97706", "#0284c7"][: len(sev_counts)], height=0.55)
    ax2.set_xlabel("City-Day Alert Episodes", fontsize=9.5)
    ax2.set_title("Gold Alert Mart Breakdown (mart_heat_pollution_alerts)", fontsize=10.5, fontweight="bold")
    ax2.grid(axis="x", alpha=0.3)
    for idx, val in enumerate(sev_counts.values):
        ax2.text(val + 0.5, idx, str(val), va="center", fontsize=9, fontweight="bold")
    ax2.set_xlim(0, max(10, int(sev_counts.max()) + 6))

    fig.tight_layout()
    p3 = fig_dir / "medallion_quality_funnel.png"
    fig.savefig(p3, dpi=160)
    plt.close(fig)

    for p in (p1, p2, p3):
        shutil.copy2(p, ss_dir / p.name)
        shutil.copy2(p, docs_dir / p.name)


def main() -> None:
    root = Path(__file__).resolve().parent.parent
    bronze_dir = root / "data" / "bronze"
    silver_dir = root / "data" / "silver"
    warehouse_dir = root / "data" / "warehouse"
    results_dir = root / "results"
    fig_dir = results_dir / "figures"
    ss_dir = root / "site" / "public" / "screenshots"
    site_data_dir = root / "site" / "public" / "data"
    docs_dir = root / "docs" / "assets"

    for d in (warehouse_dir, results_dir, fig_dir, ss_dir, site_data_dir, docs_dir):
        d.mkdir(parents=True, exist_ok=True)

    print(f"1. Fetching REAL Open-Meteo weather + air-quality Bronze ({START_DATE}..{END_DATE})...")
    bronze_manifest = ingest_bronze_range(START_DATE, END_DATE, bronze_dir, sleep_s=0.15)
    print(f"   Bronze ingested: {bronze_manifest['bronze_rows']} rows across {bronze_manifest['partitions_written']} partitions")

    print("2. Running REAL PySpark Bronze -> Silver dedupe, bounds validation & quarantine...")
    silver_summary = run_silver_transform(bronze_dir, silver_dir)
    print(
        f"   Silver written: {silver_summary.silver_rows_written} rows | "
        f"dupes removed: {silver_summary.duplicates_removed} | quarantined: {silver_summary.quarantined_rows}"
    )

    print("3. Running REAL dbt build (seeds + Star Schema Gold marts + all dbt contract tests)...")
    dbt_bin = str(Path(sys.executable).parent / "dbt")
    db_path = warehouse_dir / "zephyr_gold.duckdb"
    if db_path.exists():
        db_path.unlink()
    env = {
        **os.environ,
        "ZEPHYR_DUCKDB_PATH": str(db_path.resolve()),
        "ZEPHYR_SILVER_GLOB": str((silver_dir / "eu_climate_hourly" / "**" / "*.parquet").resolve()),
    }
    subprocess.run(
        [dbt_bin, "build", "--profiles-dir", ".", "--project-dir", "."],
        cwd=root / "dbt_project",
        env=env,
        check=True,
    )

    print("4. Exporting Gold marts to CSV, quality report JSON, and Next.js showcase JSON...")
    con = duckdb.connect(str(db_path), read_only=True)
    gold_df = con.execute("SELECT * FROM fct_eu_climate_daily ORDER BY date_key, city_id").df()
    alerts_df = con.execute("SELECT * FROM mart_heat_pollution_alerts ORDER BY date_key DESC, temp_max_c DESC").df()
    regions_df = con.execute("SELECT * FROM dim_region ORDER BY country_code, city_name").df()
    con.close()

    gold_df["date_key"] = gold_df["date_key"].astype(str)
    alerts_df["date_key"] = alerts_df["date_key"].astype(str)

    gold_df.to_csv(results_dir / "eu_climate_daily_gold.csv", index=False)
    alerts_df.to_csv(results_dir / "eu_heat_aqi_alerts.csv", index=False)

    # Parse dbt run_results.json for exact test pass counts
    dbt_results_path = root / "dbt_project" / "target" / "run_results.json"
    dbt_results = json.loads(dbt_results_path.read_text(encoding="utf-8"))
    dbt_tests = [r for r in dbt_results["results"] if r["unique_id"].startswith("test.")]
    dbt_tests_passed = sum(1 for r in dbt_tests if r["status"] == "pass")

    report = {
        "pipeline": "zephyr-lakehouse",
        "window": {"start_date": START_DATE, "end_date": END_DATE},
        "bronze": bronze_manifest,
        "silver": silver_summary.__dict__,
        "gold": {
            "dim_region_rows": int(len(regions_df)),
            "fct_eu_climate_daily_rows": int(len(gold_df)),
            "mart_heat_pollution_alerts_rows": int(len(alerts_df)),
            "peak_temp_c": float(gold_df["temp_max_c"].max()),
            "peak_temp_city": str(gold_df.loc[gold_df["temp_max_c"].idxmax(), "city_name"]),
            "peak_temp_date": str(gold_df.loc[gold_df["temp_max_c"].idxmax(), "date_key"]),
            "mean_pm2_5_ugm3": round(float(gold_df["pm2_5_mean_ugm3"].mean()), 2),
        },
        "dbt_quality_contracts": {
            "total_tests": len(dbt_tests),
            "passed": dbt_tests_passed,
            "failed": len(dbt_tests) - dbt_tests_passed,
        },
    }
    (results_dir / "pipeline_quality_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")

    # Export clean compact JSON for interactive Lakehouse Workbench
    city_summaries = []
    for row in regions_df.itertuples():
        sub = gold_df[gold_df["city_id"] == row.city_id]
        city_alerts = alerts_df[alerts_df["city_id"] == row.city_id]
        city_summaries.append({
            "city_id": row.city_id,
            "city_name": row.city_name,
            "country_code": row.country_code,
            "country_name": row.country_name,
            "nuts2_code": row.nuts2_code,
            "temp_max_peak_c": round(float(sub["temp_max_c"].max()), 2),
            "temp_mean_c": round(float(sub["temp_mean_c"].mean()), 2),
            "pm2_5_mean_ugm3": round(float(sub["pm2_5_mean_ugm3"].mean()), 2),
            "european_aqi_max": round(float(sub["european_aqi_max"].max()), 1),
            "alert_days": int(len(city_alerts)),
            "daily": [
                {
                    "date": r.date_key,
                    "temp_max_c": float(r.temp_max_c),
                    "temp_mean_c": float(r.temp_mean_c),
                    "pm2_5_mean_ugm3": float(r.pm2_5_mean_ugm3),
                    "european_aqi_max": float(r.european_aqi_max),
                    "thermal_band": r.thermal_stress_band,
                    "aqi_band": r.air_quality_band,
                }
                for r in sub.itertuples()
            ],
        })

    workbench_payload = {
        "report": report,
        "cities": city_summaries,
        "lineage": [
            {"id": "bronze", "layer": "Bronze", "engine": "Open-Meteo -> Partitioned JSONL", "rows": report["bronze"]["bronze_rows"], "contract": "dt=YYYY-MM-DD/country=XX"},
            {"id": "silver", "layer": "Silver", "engine": "PySpark 4 + Iceberg v2 Schema", "rows": report["silver"]["silver_rows_written"], "contract": "StructType + Dedupe + Bounds"},
            {"id": "quarantine", "layer": "Quarantine", "engine": "PySpark Dead-Letter Table", "rows": report["silver"]["quarantined_rows"], "contract": "Isolates out-of-range rows"},
            {"id": "staging", "layer": "dbt Staging", "engine": "stg_silver_observations (DuckDB)", "rows": report["silver"]["silver_rows_written"], "contract": "Typed SQL view over Silver"},
            {"id": "gold_fact", "layer": "Gold Fact", "engine": "fct_eu_climate_daily + dim_region", "rows": report["gold"]["fct_eu_climate_daily_rows"], "contract": f"{dbt_tests_passed}/{len(dbt_tests)} dbt tests passed"},
            {"id": "gold_alerts", "layer": "Gold Mart", "engine": "mart_heat_pollution_alerts", "rows": report["gold"]["mart_heat_pollution_alerts_rows"], "contract": "Heat >= 28°C or WHO PM2.5/AQI"},
        ],
    }
    (site_data_dir / "lakehouse_gold.json").write_text(json.dumps(workbench_payload, indent=2), encoding="utf-8")

    print("5. Rendering 3 publication-grade matplotlib figures...")
    render_figures(gold_df, alerts_df, report, fig_dir, ss_dir, docs_dir)
    print("[OK] Full real zephyr-lakehouse pipeline, Gold CSVs, dbt tests & figures complete!")


if __name__ == "__main__":
    main()
