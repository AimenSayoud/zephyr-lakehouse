import type { ProjectConfig } from '@/types/project';

export const PROJECT: ProjectConfig = {
  slug: 'zephyr-lakehouse',
  name: 'zephyr-lakehouse',
  badgeText: 'Data Lakehouse · CI Verified',
  domainKicker: 'Medallion Data Engineering · PySpark, Iceberg, dbt, Airflow & Azure Terraform',
  headline: 'Idempotent European climate & air-quality medallion lakehouse from Open-Meteo to dbt Gold marts.',
  summary:
    'Production-style Bronze → Silver → Gold lakehouse processing 4,032 real July 2025 hourly weather and air-quality observations across 12 European NUTS-2 hubs with explicit PySpark schemas, dead-letter quarantine routing, Apache Iceberg v2 DDL, a 22-test dbt Star Schema on DuckDB, Apache Airflow TaskFlow DAGs, and Azure ADLS Gen2 Terraform IaC.',
  problemStatement:
    'Environmental and telemetry pipelines frequently load raw API payloads straight into analytics tables without schema contracts, deduplication, or partition idempotency—causing duplicate metrics on backfills and silently poisoning downstream dashboards when upstream sensors emit out-of-bounds readings.',
  solutionOverview:
    'Separates immutable partitioned Bronze JSONL ingestion (`dt=YYYY-MM-DD/country=XX`), explicit PySpark `StructType` Silver cleansing with physical-bounds quarantine routing and Apache Iceberg v2 table definitions, and version-controlled dbt Star Schema Gold marts (`dim_region`, `dim_date`, `fct_eu_climate_daily`, `mart_heat_pollution_alerts`) gated by 22 automated data-contract tests.',
  repoUrl: 'https://github.com/AimenSayoud/zephyr-lakehouse',
  ciBadgeUrl: 'https://github.com/AimenSayoud/zephyr-lakehouse/actions/workflows/ci.yml/badge.svg',
  ciRunUrl: 'https://github.com/AimenSayoud/zephyr-lakehouse/actions',
  licenseLabel: 'MIT License',
  hasCitation: true,
  heroMedia: {
    src: '/screenshots/eu_climate_heatmap.png',
    alt: 'Real July 2025 European heatwave daily max temperature heatmap across 12 NUTS-2 metropolitan hubs',
    caption: 'July 2025 EU heatwave daily max temperature (peak 38.7 °C in Paris) — Gold mart fct_eu_climate_daily',
    meta: '4,032 real hourly rows · 22/22 dbt tests',
  },
  datasets: [
    {
      name: 'Gold Star Schema Daily Fact Table',
      format: 'CSV',
      summary: '168 verified city-day climate & air-quality rows (temp min/mean/max, humidity, solar, PM2.5, PM10, NO2, EU AQI) across 12 EU hubs.',
      repoPath: 'results/eu_climate_daily_gold.csv',
    },
    {
      name: 'European Heat & Air-Quality Alerts Mart',
      format: 'CSV',
      summary: '108 actionable city-day episodes flagging thermal stress (>= 28 °C / >= 32 °C) and WHO PM2.5 / EU AQI advisories.',
      repoPath: 'results/eu_heat_aqi_alerts.csv',
    },
    {
      name: 'NUTS-2 Metropolitan Dimension Seed',
      format: 'CSV',
      summary: 'Reference table for 12 European metropolitan regions (NL, DE, PL, FR, BE, AT, CH, LU) with NUTS-2 codes, coordinates & population.',
      repoPath: 'dbt_project/seeds/eu_regions.csv',
    },
    {
      name: 'Pipeline Volume & dbt Contract Audit',
      format: 'JSON',
      summary: 'Full Bronze → Silver → Gold row-count audit and exact 22/22 dbt data-contract test summary.',
      repoPath: 'results/pipeline_quality_report.json',
    },
  ],
  theme: {
    accentLight: '#1d4ed8',
    accentDark: '#60a5fa',
    accentSoftLight: '#e8f0fe',
    accentSoftDark: '#122646',
    accentInkLight: '#ffffff',
    accentInkDark: '#071429',
    signalLight: '#c2410c',
    signalDark: '#fb923c',
  },
  metrics: [
    { label: 'Real Hourly Telemetry', value: '4,032 Rows', note: '12 EU NUTS-2 cities · Jul 1–14, 2025' },
    { label: 'dbt Data Contracts', value: '22 / 22 Pass', note: 'PK, FK, accepted values & bounds SQL' },
    { label: 'Peak Heatwave', value: '38.7 °C', note: 'Paris (2025-07-01) · 108 alert days' },
    { label: 'Cloud & CI Gate', value: 'Azure ADLS + PySpark', note: 'Terraform validate + Java 17 Spark CI' },
  ],
  pipelineCaption:
    'End-to-end medallion architecture orchestrated by Apache Airflow, cleansed in PySpark with Iceberg v2 contracts, modeled in dbt Star Schema, and provisioned on Azure ADLS Gen2.',
  pipelineStages: [
    { step: '01', title: 'Bronze Ingest', subtitle: 'Open-Meteo APIs', detail: '112 dt/country JSONL partitions' },
    { step: '02', title: 'PySpark Silver', subtitle: 'Iceberg v2 + Quarantine', detail: 'StructType · Dedupe · Bounds', accent: true },
    { step: '03', title: 'dbt Gold Marts', subtitle: 'DuckDB Star Schema', detail: '22/22 SQL & schema tests' },
    { step: '04', title: 'Orchestrate & IaC', subtitle: 'Airflow + Azure ADLS', detail: 'Idempotent ds · Terraform' },
  ],
  modules: [
    { path: 'lakehouse/bronze_ingest.py', role: 'Fetches real Open-Meteo ERA5 weather & EU air-quality hourly series into dt/country Bronze JSONL', stack: 'Python · stdlib HTTP' },
    { path: 'lakehouse/silver_transform.py', role: 'PySpark explicit StructType enforcement, deterministic dedupe, physical-bounds quarantine & partition overwrite', stack: 'PySpark · Iceberg v2' },
    { path: 'dbt_project/models/', role: 'Staging, intermediate daily aggregations, Star Schema dims/facts (`fct_eu_climate_daily`, `mart_heat_pollution_alerts`)', stack: 'dbt Core · DuckDB SQL' },
    { path: 'dbt_project/tests/', role: 'Custom singular SQL data-contract tests enforcing physical bounds & city-date grain uniqueness', stack: 'dbt test · SQL' },
    { path: 'airflow/dags/', role: 'Daily scheduled TaskFlow DAG (`ingest_eu_climate.py`) & parameterized backfill DAG (`backfill_history.py`)', stack: 'Apache Airflow 2.10' },
    { path: 'infra/terraform/azure/', role: 'Azure ADLS Gen2 storage account (`is_hns_enabled`), medallion filesystems, lifecycle tiering & Managed Identity RBAC', stack: 'Terraform · Azure' },
  ],
  decisions: [
    {
      title: 'Medallion separation with dead-letter quarantine',
      rationale:
        'Keeping Bronze immutable lets us replay transformations cheaply when business logic evolves, while PySpark Silver routes physically impossible sensor glitches (e.g., 99.9 °C or negative PM2.5) to `eu_climate_quarantine` instead of failing silently or corrupting Gold.',
    },
    {
      title: 'PySpark for distributed cleansing, dbt for SQL marts & contracts',
      rationale:
        'PySpark handles programmatic deduplication, partition overwrites, and schema enforcement cleanly; dbt owns declarative Star Schema modeling, referential-integrity tests (`relationships` to `dim_region`/`dim_date`), and portable SQL targeting DuckDB locally or Databricks/Snowflake in production.',
    },
    {
      title: 'Idempotent partition overwrites keyed on logical execution date',
      rationale:
        'Both Airflow DAGs and PySpark dynamic partition overwrites key strictly on logical `ds` (`YYYY-MM-DD`) rather than wall-clock timestamps—verified by re-running the same partition twice in `pytest` with identical Silver row counts.',
    },
    {
      title: 'Single-cloud Azure ADLS Gen2 Terraform + real CI execution',
      rationale:
        'Rather than duplicating shallow boilerplate across multiple clouds, IaC focuses cleanly on Azure ADLS Gen2 (matching strong NL/DE enterprise demand) and CI runs real Java 17 PySpark + `dbt build` over the committed Bronze dataset on every push.',
    },
  ],
  stack: ['Python 3.12', 'PySpark', 'Apache Iceberg v2', 'dbt Core', 'DuckDB', 'SQL Star Schema', 'Apache Airflow', 'Terraform (Azure ADLS Gen2)', 'Docker Compose', 'MinIO', 'pytest', 'Ruff'],
  quickstartCommands: [
    'git clone https://github.com/AimenSayoud/zephyr-lakehouse.git && cd zephyr-lakehouse',
    'python3 -m venv .venv && source .venv/bin/activate && pip install -e ".[dev]"',
    'zephyr silver && pytest -v',
    'cd dbt_project && dbt build --profiles-dir . --project-dir .',
  ],
  screenshots: [
    {
      src: '/screenshots/eu_climate_heatmap.png',
      title: 'Real July 2025 European Heatwave Heatmap (12 NUTS-2 Hubs)',
      caption: 'Generated from Gold mart `fct_eu_climate_daily`: tracks daily max temperatures across 12 European metropolitan hubs during the July 1–14, 2025 heatwave (peaking at 38.7 °C in Paris).',
    },
    {
      src: '/screenshots/eu_aqi_vs_temp.png',
      title: 'Peak Thermal Stress vs. Fine Particulate Air Quality (PM2.5)',
      caption: 'Side-by-side comparison of 14-day peak daily max temperatures and mean PM2.5 concentrations against the 32 °C extreme heat and 15 µg/m³ WHO 24-hour guidelines.',
    },
    {
      src: '/screenshots/medallion_quality_funnel.png',
      title: 'Medallion Row Flow & Gold Alert Episode Breakdown',
      caption: 'Tracks record volume from 4,032 raw Bronze hourly observations through PySpark Silver into 168 Gold city-days and 108 categorized heat/AQI alerts.',
    },
  ],
  labTitle: 'Medallion Lineage & European Gold Mart Workbench',
  labSubtitle: 'Inspect verified Bronze → Silver → Gold row volumes, dbt data contracts, and real July 2025 climate & air-quality metrics across 12 European cities.',
};
