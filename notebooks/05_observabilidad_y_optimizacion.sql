-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 05 — Observability & Delta Lake Optimization
-- MAGIC
-- MAGIC This notebook performs:
-- MAGIC 1. **Liquid Clustering & `OPTIMIZE`** on `bronze_weather_raw` (manual OPTIMIZE evidence; materialized views are maintained automatically by the pipeline and do not support OPTIMIZE).
-- MAGIC 2. **Storage & Lineage Inspection** via `DESCRIBE DETAIL` and `DESCRIBE HISTORY` on the `fact_weather_hourly` materialized view (liquid clustering evidence: `CLUSTER BY (location_id, date_key)`).
-- MAGIC 3. **System Tables Observability** querying shared views over `system.access.audit` and `system.lakeflow.job_run_timeline`.
-- MAGIC 4. **Medallion Layer Row Count Summary** across Bronze, Silver, and Gold.

-- COMMAND ----------

CREATE WIDGET TEXT catalog_name DEFAULT 'meteo_project';
CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Liquid Clustering & Table Optimization (`bronze_weather_raw`)
-- MAGIC > Liquid Clustering (`CLUSTER BY (location_id, date_key)`) is declared directly on the `fact_weather_hourly` materialized view in `src/pipeline_dlt.sql` (evidence in section 2 via `DESCRIBE DETAIL`: `clusteringColumns`). Materialized views are maintained automatically by the pipeline and do not support `OPTIMIZE`, so the manual `OPTIMIZE` evidence runs on the `bronze_weather_raw` streaming table.

-- COMMAND ----------

OPTIMIZE bronze_weather_raw;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Table Metadata & Delta History (`bronze_weather_raw`) + Liquid Clustering evidence (`fact_weather_hourly`)
-- MAGIC > DESCRIBE DETAIL and DESCRIBE HISTORY run on the `bronze_weather_raw` streaming table (the OPTIMIZE target; DESCRIBE DETAIL/HISTORY do not accept materialized views). The history shows the OPTIMIZE commit. The liquid clustering evidence for the `fact_weather_hourly` materialized view is `CLUSTER BY (location_id, date_key)` in SHOW CREATE TABLE (materialized views are reclustered automatically by the pipeline).

-- COMMAND ----------

DESCRIBE DETAIL bronze_weather_raw;

-- COMMAND ----------

DESCRIBE HISTORY bronze_weather_raw;

-- COMMAND ----------

SHOW CREATE TABLE fact_weather_hourly;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. System Tables: Audit & Lakeflow Job Timeline
-- MAGIC > Note: These queries use the shared views `workspace.default.vw_system_access_audit` and `workspace.default.vw_system_job_run_timeline`, owned by the workspace user, so the job's run-as service principal can read the system tables without direct system-schema permissions (which only account/metastore admins can grant).

-- COMMAND ----------

SELECT
  event_time,
  user_identity.email AS principal,
  service_name,
  action_name,
  request_params.full_name_arg AS target_object,
  response.status_code AS status_code
FROM workspace.default.vw_system_access_audit
WHERE event_date >= current_date() - INTERVAL 7 DAYS
  AND (
    user_identity.email = '349a8f77-eb90-4736-a017-a9f89add7d57'
    OR request_params.full_name_arg LIKE CONCAT(:catalog_name, '%')
  )
ORDER BY event_time DESC
LIMIT 50;

-- COMMAND ----------

SELECT
  workspace_id,
  job_id,
  run_id,
  period_start_time,
  period_end_time,
  result_state,
  termination_code,
  run_type,
  ROUND((unix_timestamp(period_end_time) - unix_timestamp(period_start_time)), 2) AS duration_seconds
FROM workspace.default.vw_system_job_run_timeline
WHERE period_start_time >= current_timestamp() - INTERVAL 7 DAYS
ORDER BY period_start_time DESC
LIMIT 30;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Medallion Pipeline Row Counts Summary

-- COMMAND ----------

SELECT 'bronze_weather_raw' AS table_name, COUNT(*) AS row_count FROM bronze_weather_raw
UNION ALL
SELECT 'bronze_locations_raw' AS table_name, COUNT(*) AS row_count FROM bronze_locations_raw
UNION ALL
SELECT 'silver_weather_clean' AS table_name, COUNT(*) AS row_count FROM silver_weather_clean
UNION ALL
SELECT 'dim_location' AS table_name, COUNT(*) AS row_count FROM dim_location
UNION ALL
SELECT 'dim_date' AS table_name, COUNT(*) AS row_count FROM dim_date
UNION ALL
SELECT 'fact_weather_hourly' AS table_name, COUNT(*) AS row_count FROM fact_weather_hourly;