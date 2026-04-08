# Gigged.AI — Databricks POC Delivery Framework

A reusable proof-of-concept framework demonstrating rapid Databricks pipeline construction, Unity Catalog governance, Azure integration patterns, and Power BI dataset modelling — purpose-built for the Gigged.AI Proof of Concept Developer role.

## What It Demonstrates

- **Rapid medallion pipeline construction** — Bronze/Silver/Gold Delta Lake architecture with schema validation, SCD Type 2 history management, and daily Gold aggregation
- **Azure integration patterns** — ADLS Gen2 path building for all medallion layers, ADF pipeline simulation with event/schedule/manual triggers, and Databricks notebook activity construction
- **Unity Catalog governance simulation** — table registration, schema validation, PII column detection, access audit logging, and lineage tracking
- **Power BI dataset modelling** — star schema construction, DAX measure generation (Total Revenue, YTD, MoM Change, Avg Duration, Unique Count), relationship validation, and topological refresh ordering

## Architecture

```
                         ┌──────────────────────────────────────────┐
                         │         GIGGED.AI POC FRAMEWORK           │
                         └──────────────────────────────────────────┘

  ┌──────────┐    ADF     ┌──────────┐  PySpark   ┌──────────────────────────┐
  │  Source  │──Trigger──▶│  ADLS    │────────────▶│  Databricks Delta Lake   │
  │  Systems │            │  Gen2    │            │  Bronze → Silver → Gold  │
  │  (API/   │            │ (ADLS    │            │                          │
  │  CSV/DB) │            │  Path    │            │  BronzeIngestion:        │
  └──────────┘            │  Builder)│            │  - Schema validation     │
                          └──────────┘            │  - Null detection        │
                                                  │  - Batch metadata        │
                          ┌──────────┐            │                          │
                          │  Unity   │            │  SilverTransformer:      │
                          │  Catalog │◀───────────│  - MD5 deduplication    │
                          │ (govern) │  govern    │  - Business rules        │
                          └──────────┘            │  - SCD Type 2            │
                                                  │                          │
                          ┌──────────┐            │  GoldAggregator:         │
                          │ Power BI │◀───────────│  - Daily metrics         │
                          │ Dataset  │  Gold      │  - KPI summary           │
                          │ Builder  │  tables    └──────────────────────────┘
                          └──────────┘

                          ┌──────────┐
                          │  DQ      │
                          │ Engine   │  NOT_NULL / UNIQUE / RANGE / REGEX / REFERENTIAL
                          └──────────┘
```

## Tech Stack

| Component | Technology |
|-----------|------------|
| Pipeline framework | Pure Python (stdlib only, no cloud SDKs for tests) |
| Medallion architecture | Bronze/Silver/Gold Delta Lake pattern |
| Governance simulation | Unity Catalog (UnityGoverningEngine) |
| Azure integration | ADF trigger simulation, ADLS Gen2 path builder |
| Power BI | Star schema, DAX measures, refresh ordering |
| Testing | pytest (~45 tests) |

## Project Structure

```
gigged-ai-databricks-poc-developer-poc/
├── README.md
├── requirements.txt
├── .gitignore
├── .env.example
├── src/
│   ├── poc_pipeline.py          # BronzeIngestion, SilverTransformer, GoldAggregator
│   ├── data_governance.py       # UnityGoverningEngine + DQEngine
│   ├── azure_integration.py     # ADLSPathBuilder + ADFPipelineSimulator
│   └── power_bi_dataset.py      # PowerBIDatasetBuilder, DAX measures, star schema
└── tests/
    ├── test_poc_pipeline.py      # ~20 tests: Bronze/Silver/Gold pipeline
    ├── test_data_governance.py   # ~15 tests: Unity Catalog + DQ Engine
    └── test_azure_integration.py # ~10 tests: ADLS paths + ADF simulation
```

## How to Run Tests

```bash
# Install dependencies
pip install -r requirements.txt

# Run all tests
pytest tests/ -v

# Run with coverage
pytest tests/ -v --cov=src --cov-report=term-missing
```

## Key Modules

### `src/poc_pipeline.py`
- `DataIngestionConfig` — ingestion job configuration (source format, schema, batch ID)
- `BronzeIngestion` — schema validation, null detection, batch metadata, stats tracking
- `SilverTransformer` — MD5 deduplication, business rules (revenue_gbp, duration_mins), SCD Type 2
- `GoldAggregator` — daily dimension aggregation, KPI summary

### `src/data_governance.py`
- `UnityGoverningEngine` — table registration, schema validation, PII detection, access audit, lineage
- `DQEngine` — configurable DQ rules (NOT_NULL, UNIQUE, RANGE, REGEX, REFERENTIAL), report generation

### `src/azure_integration.py`
- `ADLSPathBuilder` — ADLS Gen2 `abfss://` path construction for Bronze/Silver/Gold layers
- `ADFPipelineSimulator` — ADF trigger simulation, Databricks activity builder, cost estimation

### `src/power_bi_dataset.py`
- `PowerBIDatasetBuilder` — star schema construction, DAX measure generation, relationship validation, refresh ordering

## Design Patterns Demonstrated

1. **Medallion architecture**: Bronze (raw + metadata) → Silver (deduped + typed + SCD2) → Gold (aggregated KPIs)
2. **SCD Type 2**: History preservation with `is_current`, `valid_from`, `valid_to` tracking
3. **Unity Catalog governance**: Table ACL simulation, PII flagging, lineage registration, audit logging
4. **DQ assertion framework**: Multi-rule engine with ERROR/WARNING severity and markdown reporting
5. **ADF integration patterns**: Event-driven triggers, Databricks notebook activities, cost estimation
6. **Power BI semantic layer**: Star schema, DAX measures (Total Revenue, YTD, MoM, Avg Duration, Unique Count)
