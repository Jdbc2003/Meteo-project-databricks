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
        B1["Bronze: bronze_weather_raw (ST — STREAM read_files)"] --> S["Silver: silver_weather_clean (MV — Explode, Expectations, Dedup)"]
        B2["Bronze: bronze_locations_raw (ST — STREAM read_files)"] -->|"enriquece por city_id (subquery dedup)"| S
        S --> DD["Gold: dim_date (MV — PK: date_key)"]
        S --> F["Gold: fact_weather_hourly (MV — PK: weather_event_id, FK RELY a dim_location, CLUSTER BY)"]
        DD --> F
    end

    VOL --> B1
    VOL --> B2

    DL["Gold: dim_location — tabla Delta real (PK: location_id) creada por el ADMIN en 04a, FUERA del pipeline"]
    DL -->|"FK informativa (RELY)"| F

    subgraph GOV["Gobernanza UC (04a admin) + Validación SP (04b) + Observabilidad (05)"]
        direction TB
        G1["04a: tags pii_geo, country_access_mapping, Row Filter (country), Column Mask (coords), Grants mínimo privilegio"]
        G2["Job: run_meteo_pipeline → 03 → 04b (sp_validation) → 05 → 06 (metric view)"]
    end

    G1 -.->|"filter + mask solo sobre tablas reales"| DL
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
  - `dim_location` — **tabla Delta real creada por el administrador en el notebook 04a** (fuera del pipeline; PK: `location_id`). El pipeline **nunca la lee**: los row filters/column masks solo se pueden adjuntar a tablas reales (ALTER TABLE rechaza MVs) y un pipeline que mantuviera su propia tabla gobernada corrompería el refresh cuando su dueño (`run_as`, en prod el SP) esté mapeado (hallazgo empírico del proyecto, ver Decisiones de diseño). La FK del fact queda declarada `RELY`.
  - `dim_date` (MV, PK: `date_key`)
  - `fact_weather_hourly` (MV, PK: `weather_event_id`, FKs RELY: `location_id` → `dim_location`, `date_key` → `dim_date`, `CLUSTER BY (location_id, date_key)`) con expectations estrictas `ON VIOLATION DROP ROW` sobre límites físicos (`temperature_2m BETWEEN -60 AND 60`, `relative_humidity_2m BETWEEN 0 AND 100`, `precipitation >= 0`, `wind_speed_10m >= 0`); `location_id` se toma de `silver.city_id` sin join a la dimensión gobernada.

### 4. Unity Catalog Governance & Service Principal Validation (`notebooks/04a_setup_gobernanza_admin.sql` + `notebooks/04b_validacion_lector_sp.sql`)
- **04a (manual del administrador, fuera del job):** crea `dim_location` como tabla Delta real y aplica la gobernanza fina sobre la capa Gold. El job corre con `run_as` el Service Principal y este no puede auto-otorgarse privilegios, por eso 04a es un paso manual por entorno.
- **Column Tags:** marca `latitude` y `longitude` con `sensitivity = 'pii_geo'` y `classification = 'restricted'`.
- **Row-Level Security (Row Filter):** `fn_filter_country_by_sp`, respaldado por la tabla de mapeo `country_access_mapping` (no lógica fija), restringe al Service Principal `Meteo-project` a los registros de **Costa Rica**; los administradores sin mapeo conservan visibilidad completa. Los filters/masks aplican también al dueño de la tabla (verificado empíricamente).
- **Dynamic Data Masking (Column Mask):** `fn_mask_coordinates` redondea `latitude`/`longitude` al grado entero para cualquier principal mapeado (incluido el SP), ocultando la precisión geoespacial exacta.
- **Least Privilege:** el SP recibe `USE CATALOG/SCHEMA` + `SELECT` solo sobre `dim_location`, `dim_date`, `fact_weather_hourly` y `country_access_mapping` (necesaria porque el filter/mask evalúa `current_user()` con los derechos del invocador), más `SELECT` sobre Bronze/Silver y `MODIFY` sobre `bronze_weather_raw` únicamente porque las tareas 03/05 del job corren con `run_as` el SP.
- **04b (tarea `sp_validation` del job):** valida el perfil del SP — `SHOW GRANTS`, `dim_location` filtrada a Costa Rica con coordenadas redondeadas y joins al fact.

### 5. Delta Lake Optimization & System Tables Observability (`notebooks/05_observabilidad_y_optimizacion.sql`)
- **Liquid Clustering** declarado en la MV `fact_weather_hourly` (`CLUSTER BY (location_id, date_key)`; evidencia: `SHOW CREATE TABLE`). Las MVs se mantienen y reclusterean automáticamente y no soportan `OPTIMIZE`, por lo que el `OPTIMIZE` manual se ejecuta sobre la streaming table `bronze_weather_raw` (el commit queda evidenciado en `DESCRIBE HISTORY`).
- **`DESCRIBE DETAIL` / `DESCRIBE HISTORY`** sobre `bronze_weather_raw` (las MVs no son aceptadas por estos comandos).
- **System Tables:** auditoría de accesos (`system.access.audit`) y línea de tiempo de jobs (`system.lakeflow.job_run_timeline`) consultadas a través de vistas compartidas (`workspace.default.vw_system_access_audit` / `vw_system_job_run_timeline`), de modo que el SP del job pueda leer la evidencia sin permisos directos sobre el schema `system`.

---

### 6. Semantic Layer de Consumo: Metric View + AI/BI Dashboards (`src/metric_view.sql`, `notebooks/06_metric_view_y_dashboard.sql`, `dashboards/`)
- **Metric view `mv_weather_metrics` (Unity Catalog):** capa semántica de consumo sobre el star schema Gold. Fuente `fact_weather_hourly` con joins `many_to_one` (`rely: at_most_one_match`, justificados por PKs deduplicadas) a `dim_location` y `dim_date`; expone **7 dimensiones** (ciudad, país, región, fecha, día de semana, fin de semana, hora) y **7 medidas** (temp. prom/máx/mín, humedad, precipitación total, viento, conteo) con `display_name`, `comment`, `synonyms` y `format` — cada KPI se define **una sola vez** y cualquier consumidor (dashboard, SQL, Genie/IA) lo reutiliza vía `MEASURE()`.
- **Definición única en el repo (`src/metric_view.sql`, `CREATE VIEW ... WITH METRICS LANGUAGE YAML`) y re-creación por el job:** la 5ª tarea `metric_view_semantic_layer` ejecuta el notebook 06, que hace `CREATE OR REPLACE VIEW ... WITH METRICS` en el esquema del entorno y **re-aplica `GRANT SELECT` al SP** (un reemplazo pierde los grants previos — mismo patrón least-privilege de 04a). En prod la tarea corre con `run_as` el SP, que queda como owner de la MV.
- **AI/BI Dashboards como recurso DAB (`dashboards/*.lvdash.json` + `resources/dashboards.yml`):** un dashboard por entorno cuyo dataset importa la metric view **por `asset_name`** (`meteo_project.meteo_project_dev/prod.mv_weather_metrics`) — sin SQL duplicado. Widgets: 2 contadores KPI, curva horaria por capital, barras por capital y tabla resumen, **todos agregando con `MEASURE()`**; verificados con las mismas cifras del Gold (287 observaciones; San José 47 tras el rechazo de la fila mala).

### 7. CI/CD: despliegue continuo de PROD con GitHub Actions (`.github/workflows/deploy_prod.yml`)
- **Trigger:** cada push a `main` (flujo feat → dev → main vía PRs) o ejecución manual (`workflow_dispatch`).
- **Autenticación M2M:** el workflow corre como el Service Principal del proyecto (`Meteo-project`) con client credentials (`DATABRICKS_CLIENT_ID` / `DATABRICKS_CLIENT_SECRET` / `DATABRICKS_HOST` como secrets de GitHub), no como un usuario personal — mismo principio `run_as` del target prod.
- **Pasos:** checkout → setup de la CLI → `current-user me` (verifica la identidad M2M) → `bundle validate -t prod` → `bundle deploy -t prod --auto-approve --force`. El paso `bundle run` queda comentado (en Free Edition cada corrida consume compute del workspace).
- **Permisos para el deployer de CI:** el SP conserva `CAN_MANAGE` sobre el job y los dashboards (concedidos una vez, persistentes). El job y el pipeline quedan **sin** bloque `permissions`: un PUT del DAB reemplaza la ACL completa y, al perder el `IS_OWNER` del dueño humano, la API lo interpreta como cambio de dueño — solo permitido a workspace admins (403 cuando el CI corre como el SP, que no lo es). El dashboard sí declara permisos por-recurso (el CI lo crea y por tanto puede gestionarlos).
- **Prod se despliega exclusivamente por CI:** cada identidad mantiene su propio estado de bundle (el CLI guarda `.bundle` en la home del deployer), así que un deploy local de prod como usuario crearía recursos duplicados junto a los del SP. Deploys locales: solo `dev`.
- **`profile: prod` eliminado** del target prod: la autenticación del CI viene solo de variables de entorno, sin `~/.databrickscfg`.

---

## Cumplimiento de la Rúbrica (10%)

> Los opcionales NO sustituyen componentes obligatorios no presentados.

| Ítem | Requisito (PDF) | Dónde se cumple | Evidencia verificada |
| --- | --- | --- | --- |
| **V1** | Carga incremental por lotes | `scripts/extract_open_meteo.py` + Auto Loader (`STREAM read_files`) | Notebook 03 §1: conteo por `source_file` (batch 1: SJO/PTY/BOG; batch 2: MEX/LIM/SCL + archivo con fila mala) |
| **V2** (obligatorio, 25%) | Tipificación + manejo de nulos + dedup por clave de negocio | `silver_weather_clean` (MV) | Notebook 03 §2: antes (bronze explotado con nulos) vs. después (288 filas, 0 nulos, dedup `(city_id, event_timestamp)` con `QUALIFY` + `TRY_CAST`) |
| **C1** | Capa Gold + ≥2 reglas de calidad + fila mala rechazada | `fact_weather_hourly` (MV) | 4 expectations en silver + 7 en fact (`ON VIOLATION DROP ROW`); San José 47 filas vs. 48 del resto: la fila inyectada (`city_id` null, temp 999.9) fue rechazada |
| **C2** | Job ≥3 tareas + dependencias + retries + trigger + corrida exitosa | `resources/job.yml` | 5 tareas encadenadas (`run_meteo_pipeline` → `03` → `04b` → `05` → `metric_view_semantic_layer`), `max_retries` 2/1/1/1/1 con intervalos de 30 s, schedule 06:00 America/Costa_Rica (pausado) + disparo manual; corridas dev y prod SUCCESS con `run_as` SP |
| **C3** | Schemas por entorno + least privilege (SHOW GRANTS) + row filter/column mask con tabla de mapeo + tags | Notebooks 04a (admin) / 04b (SP) | `meteo_project_dev` / `meteo_project_prod`; grants de mínimo privilegio al SP; `country_access_mapping` + `fn_filter_country_by_sp` (SP → Costa Rica) + `fn_mask_coordinates` (redondeo a grado); tags `pii_geo`/`restricted` en coordenadas |
| **C4** | Git + branch + PR merged a main + DAB con dev y prod | Repo + `databricks.yml` | Branch `feat/meteo-project-dab` → PR a `main`; targets `dev`/`prod` desplegados (prod con `run_as` SP y recursos adoptados vía `bundle deployment bind`) |
| **C5** | System tables + liquid clustering con OPTIMIZE + DESCRIBE DETAIL/HISTORY | Notebook 05 | Vistas `vw_system_access_audit` / `vw_system_job_run_timeline`; `OPTIMIZE bronze_weather_raw`; `DESCRIBE DETAIL/HISTORY` de bronze; `SHOW CREATE TABLE fact_weather_hourly` con `CLUSTER BY (location_id, date_key)` |
| **Opcional 02** | Service Principal con perfil de lectura | Notebook 04b | Tarea `sp_validation` del job prod ejecutada por el SP (`349a8f77-…`): SHOW GRANTS, `dim_location` solo Costa Rica, coordenadas redondeadas |
| **Opcional 06** | Star schema con PK/FK | `src/pipeline_dlt.sql` | PK `RELY` en las 3 tablas gold + FKs `RELY` del fact (evidencia `SHOW CREATE TABLE`) |
| **Opcional 08** | Spark Declarative Pipeline | `resources/pipeline.yml` | Pipeline serverless con 2 streaming tables + 3 materialized views, expectations y dedup declarativo |
| **Opcional 09** | Sección de agentes en el README | Sección siguiente | — |

## Desarrollo Asistido por Agentes (Opcional 09)

El proyecto fue desarrollado con asistencia de **Genie Code** (agente de IA de Databricks operando directamente sobre el workspace) para diseño, implementación, depuración y operación:

- **Diseño del pipeline SDP** en SQL: streaming tables con Auto Loader, materialized views, expectations, dedup declarativo, PK/FK `RELY` y liquid clustering en línea.
- **Ingeniería de gobernanza:** row filter y column mask gobernados por la tabla de mapeo `country_access_mapping` (en vez de lógica fija por principal), tags de sensibilidad y perfil de mínimo privilegio con grants explícitos.
- **Hallazgo empírico crítico** (descubierto con pruebas controladas): los row filters/column masks de Unity Catalog aplican también al dueño de la tabla; un pipeline que MANTIENE una tabla gobernada corrompe su propio refresh cuando su dueño (en prod, el SP `run_as`) está en el mapeo (fact 287→47, dim 6→1). El diseño final — `dim_location` como tabla Delta real creada por el admin y pipeline que nunca la lee — se validó repitiendo la prueba de corrupción en dev y en prod: los conteos quedaron intactos (288/287/6/2).
- **Resolución de bloqueos de plataforma** documentados en este README: adopción de recursos prod con `bundle deployment bind`, permisos por-recurso en DAB, incompatibilidades CHECK↔row-filter y MV↔ALTER TABLE, RTAS sin constraints, widgets cuyo default no resetea el valor runtime y re-materialización de notebooks en carpetas Git.
- **Operación end-to-end:** ejecución de notebooks de gobernanza, updates del pipeline (incl. full refresh), corridas de jobs dev/prod y verificación de conteos e integridad FK.

## Decisiones de diseño y hallazgos de plataforma

1. **Schemas por entorno** (`meteo_project_dev` / `meteo_project_prod`) en el catálogo `meteo_project`, con landing en un UC Volume dedicado.
2. **Silver/fact/dim_date como materialized views:** recomputan determinísticamente el dedup (`QUALIFY ROW_NUMBER()`) y las reglas de calidad en cada refresh, sin estado interno que driftar.
3. **`dim_location` fuera del pipeline** (tabla Delta real creada en 04a) por dos razones verificadas: (a) UC solo permite adjuntar row filters/column masks a tablas reales; (b) un pipeline que mantiene una tabla gobernada la leería con el contexto de su dueño y, estando mapeado (caso prod: SP), corrompería el refresh. El pipeline enriquece silver desde `bronze_locations_raw` y `fact` toma `location_id` de `silver.city_id`; la FK queda `RELY`.
4. **`run_as` SP en prod** (DAB): pipeline y job de producción son propiedad del SP. 04a queda fuera del job porque el SP no puede auto-otorgarse privilegios; lo ejecuta manualmente el admin, una vez por entorno y tras cada rebuild del Gold.
5. **Orden de bootstrap** (entorno nuevo o tras DROP de tablas Gold): deploy DAB → ejecutar 04a (crea `dim_location` + gobernanza) → update del pipeline (full refresh tras drops) → job. El update de prod requiere que `dim_location` exista para resolver la FK del fact.
6. **Carpeta Git:** los notebooks commiteados se materializan como objetos Notebook al hacer `git checkout -- <path>`; si quedan como archivos (.sql) y un job no los encuentra, borrarlos y restaurarlos desde HEAD.
7. **Limitación de permisos DAB/Free Edition:** los PUT de permisos por parte del SP de CI (no admin) fallan en recursos cuyo owner es un humano — en el pipeline requeriría metastore admin y en el job se interpreta como cambio de owner. Por eso pipeline y job van **sin** bloque `permissions` (el SP ya conserva `CAN_MANAGE` concedido manualmente) y los permisos declarados por-recurso quedan solo en el dashboard, que el CI crea.

---

## Project Structure

```text
Meteo-project-databricks/
├── .github/workflows/deploy_prod.yml         # CI/CD: deploy prod automático al push a main (M2M como SP)
├── databricks.yml                           # DAB root configuration (dev & prod targets, run_as SP en prod)
├── resources/
│   ├── pipeline.yml                         # Lakeflow SDP pipeline resource (permisos por-recurso)
│   ├── job.yml                              # Lakeflow Job (5 tareas encadenadas, retries, schedule pausado)
│   └── dashboards.yml                       # Dashboard AI/BI como recurso único (file_path por target: dev/prod)
├── src/
│   ├── pipeline_dlt.sql                     # Bronze → Silver → Gold (2 ST + 3 MV) SQL pipeline
│   └── metric_view.sql                      # Metric view mv_weather_metrics (YAML, capa semántica)
├── notebooks/
│   ├── 03_silver_metrics_y_star_schema.sql  # Evidencia V1/V2 + integridad star schema (Opcional 06)
│   ├── 04a_setup_gobernanza_admin.sql       # ADMIN: dim_location, tags, mapeo, row filter, column mask, grants
│   ├── 04b_validacion_lector_sp.sql         # Validación perfil lectura del SP (Opcional 02) — tarea sp_validation
│   ├── 05_observabilidad_y_optimizacion.sql # OPTIMIZE, DESCRIBE DETAIL/HISTORY, system tables (C5)
│   └── 06_metric_view_y_dashboard.sql       # (Re)crea la metric view + GRANT al SP — tarea metric_view_semantic_layer
├── dashboards/
│   ├── meteo_gold_dashboard_dev.lvdash.json # AI/BI Dashboard sobre la MV de dev (asset_name)
│   └── meteo_gold_dashboard_prod.lvdash.json# AI/BI Dashboard sobre la MV de prod (asset_name)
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

### Step 4: Governance setup (`04a`, manual del admin — una vez por entorno)

Ejecutar `notebooks/04a_setup_gobernanza_admin` con `target_schema` del entorno (en prod, ajustar el **valor runtime** del widget a `meteo_project_prod`, no solo el default). Crea `dim_location`, tags, mapping, filter, mask y grants.

### Step 5: Deploy and Refresh in Production (`prod` via Service Principal)
```bash
databricks bundle deploy -t prod
# Si los recursos prod ya existían con otro estado del bundle, adoptarlos con:
# databricks bundle deployment bind meteo_dlt_pipeline <pipeline_id> -t prod
# databricks bundle deployment bind meteo_end_to_end_job <job_id> -t prod
```
Tras el deploy, disparar un update del pipeline (full refresh si se dropearon tablas Gold) y verificar conteos. **Orden obligatorio:** 04a antes del update de prod, para que la FK del fact resuelva `dim_location`.

**CI/CD:** tras configurar los secrets de GitHub (`DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID`, `DATABRICKS_CLIENT_SECRET`), los deploys de prod se disparan automáticamente al mergear a `main` (sección 7) — el deploy manual queda solo para bootstrap inicial o depuración.

### Step 6: Run the End-to-End Lakeflow Job (`prod`, run_as Service Principal)
```bash
databricks bundle run meteo_end_to_end_job -t prod
```
