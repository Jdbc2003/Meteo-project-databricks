# Meteo Project — End-to-End Databricks Lakehouse with Unity Catalog & DABs

[![Databricks Asset Bundles](https://img.shields.io/badge/Databricks-Asset%20Bundles-FF3621?logo=databricks&logoColor=white)](https://docs.databricks.com/dev-tools/bundles/index.html)
[![Unity Catalog](https://img.shields.io/badge/Unity%20Catalog-Governed-1B3139)](https://docs.databricks.com/data-governance/unity-catalog/index.html)
[![Lakeflow](https://img.shields.io/badge/Lakeflow-Declarative%20Pipelines%20%26%20Jobs-00A972)](https://docs.databricks.com/aws/en/dlt/)
[![Serverless](https://img.shields.io/badge/Compute-Serverless-4285F4)](https://docs.databricks.com/compute/serverless.html)

An end-to-end **Databricks Lakehouse** data engineering project that ingests live hourly weather forecasts from the **Open-Meteo API** for six Latin American capitals, processes them through a **Medallion Architecture (Bronze → Silver → Gold Star Schema)** using **Lakeflow Spark Declarative Pipelines**, enforces fine-grained **Unity Catalog governance** (Row Filters, Column Masks, Sensitivity Tags, and Service Principal isolation), and automates deployment across `dev` and `prod` environments via **Databricks Asset Bundles (DABs)**.

---

## Architecture Overview

```mermaid
flowchart LR
    API["Open-Meteo REST API (6 LATAM Cities)"] -->|"scripts/extract_open_meteo.py (--batch 1/2, --inject-bad-row)"| VOL["UC Volume (/Volumes/meteo_project/landing/open_meteo/)"]

    subgraph LAKEFLOW["Lakeflow Spark Declarative Pipeline (Serverless)"]
        direction LR
        B1["Bronze: bronze_weather_raw (STREAM read_files)"] --> S["Silver: silver_weather_clean (Explode, Dedup, Expectations)"]
        B2["Bronze: bronze_locations_raw (STREAM read_files)"] --> S
        S --> DL["Gold: dim_location (PK: location_id)"]
        S --> DD["Gold: dim_date (PK: date_key)"]
        S --> F["Gold: fact_weather_hourly (PK: weather_event_id, Strict DROP ROW)"]
        DL --> F
        DD --> F
    end

    VOL --> B1
    VOL --> B2

    subgraph GOV["Unity Catalog Governance & Observability"]
        direction TB
        G1["04_gobernanza_y_sp.sql (Tags, Row Filter, Column Mask, SP Validation)"]
        G2["05_observabilidad_y_optimizacion.sql (Liquid Clustering, OPTIMIZE, System Tables)"]
    end

    F --> G1
    G1 --> G2
```

---

## Key Engineering Highlights & Design Decisions

### 1. Databricks Asset Bundles (`databricks.yml`, `resources/*.yml`)
- **Multi-Environment Isolation (`dev` vs. `prod`):** Parameterizes `catalog_name` (`meteo_project`), `target_schema` (`meteo_project_dev` / `meteo_project_prod`), and `sp_client_id`.
- **Service Principal Execution (`run_as`):** Production deployments run under the dedicated Service Principal `Meteo-project` (`349a8f77-eb90-4736-a017-a9f89add7d57`) rather than a personal user account, following CI/CD and least-privilege best practices.
- **Serverless-First:** Both the declarative pipeline (`serverless: true`) and Lakeflow Job tasks execute on Databricks Serverless compute, making the entire stack compatible with **Databricks Free Edition** and eliminating cluster startup overhead.

### 2. Incremental Ingestion & Quality Testing (`scripts/extract_open_meteo.py`)
- Queries Open-Meteo for **San José (CR), Ciudad de Panamá (PA), Bogotá (CO), Ciudad de México (MX), Lima (PE), and Santiago (CL)** using Python's standard library (`urllib`), requiring zero external pip dependencies.
- Supports `--batch 1` and `--batch 2` to demonstrate incremental Auto Loader (`STREAM read_files(...)`) ingestion across multiple runs.
- Supports `--inject-bad-row` to inject synthetic malformed records (`city_id: null` and `temperature_2m: 999.9`), proving that **Silver** and **Gold** expectations actively quarantine/drop invalid data while keeping valid records flowing.

### 3. Medallion & Star Schema (`src/pipeline_dlt.sql`)
- **Bronze (`bronze_weather_raw`, `bronze_locations_raw`):** Streaming tables using `STREAM read_files(...)` with `schemaHints`, `pathGlobFilter`, and `_metadata.file_path` lineage tracking.
- **Silver (`silver_weather_clean`):** Flattens nested Open-Meteo hourly arrays via `ARRAYS_ZIP` + `EXPLODE`, casts types safely, deduplicates by `(city_id, event_timestamp)` using `QUALIFY ROW_NUMBER()`, and enriches with location metadata.
- **Gold Star Schema:**
  - `dim_location` (PK: `location_id`)
  - `dim_date` (PK: `date_key`)
  - `fact_weather_hourly` (PK: `weather_event_id`, FKs: `location_id`, `date_key`) with strict `ON VIOLATION DROP ROW` expectations on physical bounds (`temperature_2m BETWEEN -60 AND 60`, `relative_humidity_2m BETWEEN 0 AND 100`, `precipitation >= 0`, `wind_speed_10m >= 0`).

### 4. Unity Catalog Governance & Service Principal Validation (`notebooks/04_gobernanza_y_sp.sql`)
- **Column Tags:** Marks `latitude` and `longitude` with `sensitivity = 'pii_geo'` and `classification = 'restricted'`.
- **Row-Level Security (Row Filter):** `fn_filter_country_by_sp` backed by `country_access_mapping` restricts the `Meteo-project` Service Principal to **`Costa Rica`** records only, while unmapped administrators retain full visibility across all 6 countries.
- **Dynamic Data Masking (Column Mask):** `fn_mask_coordinates` rounds `latitude` and `longitude` to integer degrees for the Service Principal, hiding exact geospatial precision.

### 5. Delta Lake Optimization & System Tables Observability (`notebooks/05_observabilidad_y_optimizacion.sql`)
- Applies **Liquid Clustering** (`CLUSTER BY (location_id, date_key)`) and `OPTIMIZE` on `fact_weather_hourly`.
- Inspects physical storage layout and Delta transaction logs via `DESCRIBE DETAIL` and `DESCRIBE HISTORY`.
- Queries `system.access.audit` and `system.lakeflow.job_run_timeline` for security auditing and job SLA monitoring.

---

## Project Structure

```text
Meteo-project-databricks/
├── databricks.yml                           # DAB root configuration (dev & prod targets)
├── resources/
│   ├── pipeline.yml                         # Lakeflow Spark Declarative Pipeline resource
│   └── job.yml                              # Lakeflow Job (3 chained tasks, retries, paused schedule)
├── src/
│   └── pipeline_dlt.sql                     # Bronze -> Silver -> Gold Star Schema SQL pipeline
├── notebooks/
│   ├── 04_gobernanza_y_sp.sql               # UC Tags, Row Filter, Column Mask, SHOW GRANTS & SP tests
│   └── 05_observabilidad_y_optimizacion.sql # Liquid Clustering, OPTIMIZE & System Tables queries
├── scripts/
│   └── extract_open_meteo.py                # Open-Meteo extractor & UC Volume uploader
└── README.md
```

---

## Execution Guide

### Prerequisites
- Databricks CLI (`>= v0.220` / tested with `v1.30.0`) configured with `dev` and `prod` profiles in `~/.databrickscfg`.
- Unity Catalog catalog `meteo_project`, schema `meteo_project.landing`, Volume `/Volumes/meteo_project/landing/open_meteo/`, and target schemas `meteo_project_dev` / `meteo_project_prod`.

### Step 1: Ingest Data into the Landing Volume
```bash
# Batch 1: San José, Ciudad de Panamá, Bogotá
python scripts/extract_open_meteo.py --batch 1

# Batch 2: Ciudad de México, Lima, Santiago + malformed row test
python scripts/extract_open_meteo.py --batch 2 --inject-bad-row
```

### Step 2: Validate and Deploy the DAB (`dev`)
```bash
databricks bundle validate -t dev
databricks bundle deploy -t dev
```

### Step 3: Run the End-to-End Lakeflow Job (`dev`)
```bash
databricks bundle run meteo_end_to_end_job -t dev
```

### Step 4: Deploy and Run in Production (`prod` via Service Principal)
```bash
databricks bundle validate -t prod
databricks bundle deploy -t prod
databricks bundle run meteo_end_to_end_job -t prod
```
