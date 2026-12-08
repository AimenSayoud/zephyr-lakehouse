# zephyr-lakehouse

[![CI](https://github.com/AimenSayoud/zephyr-lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/AimenSayoud/zephyr-lakehouse/actions/workflows/ci.yml)
[![Interactive Showcase](https://img.shields.io/badge/Live-Interactive%20Showcase-1d4ed8.svg)](https://aimensayoud.github.io/zephyr-lakehouse/)
[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](LICENSE)

> **Live Interactive Lakehouse Showcase:** [aimensayoud.github.io/zephyr-lakehouse](https://aimensayoud.github.io/zephyr-lakehouse/) — explore Bronze → Silver → Gold lineage, 22/22 passing dbt data contracts, and real July 2025 European heatwave & air-quality Gold marts directly in your browser.

Production-style **Medallion Data Lakehouse** (`Bronze → Silver → Gold`) for European climate & air-quality telemetry built with **PySpark**, **Apache Iceberg v2**, **dbt Core (DuckDB Star Schema)**, **Apache Airflow**, **Docker Compose**, and **Terraform (Azure ADLS Gen2)**.

![Real July 2025 European Heatwave Heatmap](results/figures/eu_climate_heatmap.png)

## Real 2025 European Climate Dataset & Verified Results (`results/`)

Ingested live from **Open-Meteo ERA5 Historical Weather & European Air Quality APIs** (`2025-07-01` to `2025-07-14`, **4,032 real hourly rows** across **12 European NUTS-2 hubs** in NL, DE, PL, FR, BE, AT, CH, LU) via [`scripts/run_real_pipeline_and_figures.py`](scripts/run_real_pipeline_and_figures.py):

| Artifact | Verified Output | Link |
|---|---|---|
| **Gold Star Schema Daily Fact** | **168 city-day rows** (peak **38.7 °C** in Paris on 2025-07-01; mean PM2.5 **6.43 µg/m³**) | [`results/eu_climate_daily_gold.csv`](results/eu_climate_daily_gold.csv) |
| **Gold Heat & AQI Alerts Mart** | **108 city-day advisory/alert episodes** (`COMPOUND_HEAT_AQI`, `EXTREME_HEAT_ALERT`, `ADVISORY`) | [`results/eu_heat_aqi_alerts.csv`](results/eu_heat_aqi_alerts.csv) |
| **Pipeline & dbt Contract Audit** | **4,032 Bronze → 4,032 Silver → 22 / 22 `dbt test` contracts passed** | [`results/pipeline_quality_report.json`](results/pipeline_quality_report.json) |
| **Heatwave Heatmap (PNG)** | 12 EU hubs × 14 days daily max temperature matrix | [`results/figures/eu_climate_heatmap.png`](results/figures/eu_climate_heatmap.png) |
| **Thermal Stress vs. PM2.5 (PNG)** | City-level peak temperature vs. 14-day mean PM2.5 against WHO guidelines | [`results/figures/eu_aqi_vs_temp.png`](results/figures/eu_aqi_vs_temp.png) |
| **Medallion Flow & Alerts (PNG)** | Bronze → Silver → Gold volume flow & alert severity breakdown | [`results/figures/medallion_quality_funnel.png`](results/figures/medallion_quality_funnel.png) |

![European Peak Thermal Stress vs PM2.5](results/figures/eu_aqi_vs_temp.png)
![Medallion Row Flow and Alert Breakdown](results/figures/medallion_quality_funnel.png)

## Architecture

```mermaid
flowchart LR
    API["Open-Meteo Public APIs\n(ERA5 Weather + EU Air Quality)"] --> AF["Apache Airflow\n(Daily + Backfill TaskFlow DAGs,\nRetries, SLAs, Logical ds)"]
    AF --> Bronze["Bronze Layer\n(112 dt/country JSONL Partitions)"]
    Bronze --> Spark["PySpark Silver ETL\n(Explicit StructType, Dedupe,\nPhysical Bounds -> Quarantine)"]
    Spark --> Silver["Silver Layer\n(Partitioned Parquet /\nApache Iceberg v2 DDL)"]
    Silver --> DBT["dbt Core (DuckDB)\n(Staging -> Int -> Star Schema\n+ 22 Automated Data Contracts)"]
    DBT --> Gold["Gold Layer\n(dim_region, dim_date,\nfct_eu_climate_daily, alerts)"]
    TF["Terraform IaC\n(Azure ADLS Gen2 + Lifecycle + RBAC)"] -.-> Bronze
```

## Repository Structure

| Path | Responsibility |
|---|---|
| `lakehouse/bronze_ingest.py` | Fetches real hourly Open-Meteo weather & air-quality JSON into `dt=YYYY-MM-DD/country=XX` Bronze partitions |
| `lakehouse/schemas.py` | Explicit PySpark `StructType` definitions & Apache Iceberg v2 DDL (`eu_climate_hourly`, `eu_climate_quarantine`) |
| `lakehouse/silver_transform.py` | Deterministic PySpark deduplication, UTC casting, physical-range validation, quarantine routing & idempotent overwrites |
| `dbt_project/` | Star Schema SQL models (`dim_region`, `dim_date`, `fct_eu_climate_daily`, `mart_heat_pollution_alerts`) + 22 schema & singular tests |
| `airflow/dags/` | Parameterized daily (`ingest_eu_climate.py`) & historical backfill (`backfill_history.py`) TaskFlow DAGs |
| `infra/terraform/azure/` | Azure ADLS Gen2 (`is_hns_enabled = true`) medallion filesystems, Bronze archival lifecycle policy & Managed Identity RBAC |
| `tests/` | Hermetic PySpark unit tests (dedupe, quarantine, partition idempotency) & Airflow DAG integrity checks |
| `site/` | Standalone Next.js 15 Interactive Lakehouse & Gold Mart Showcase deployed to GitHub Pages |

## Quick Start

```bash
git clone https://github.com/AimenSayoud/zephyr-lakehouse.git
cd zephyr-lakehouse
python3 -m venv .venv && source .venv/bin/activate
pip install -e ".[dev]"

# Run PySpark Bronze -> Silver transformation & unit tests
zephyr silver
ruff check lakehouse airflow tests
pytest -v

# Build Gold Star Schema marts & execute all 22 dbt data-contract tests
cd dbt_project
dbt build --profiles-dir . --project-dir .
```

Or launch the lean 2-container local stack (**MinIO S3 + Apache Airflow Standalone**):

```bash
docker compose up -d
```

## License

MIT — see [LICENSE](LICENSE) and [CITATION.cff](CITATION.cff).
