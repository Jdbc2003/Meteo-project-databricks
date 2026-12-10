-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 — Unity Catalog Governance & Service Principal Validation
-- MAGIC
-- MAGIC This notebook implements fine-grained governance on the Gold layer:
-- MAGIC 1. **Sensitivity Tags** on `latitude` and `longitude` columns in `dim_location`.
-- MAGIC 2. **Access Mapping Table** (`country_access_mapping`) restricting Service Principal `Meteo-project` (`349a8f77-eb90-4736-a017-a9f89add7d57`) to `Costa Rica`.
-- MAGIC 3. **Row Filter** (`fn_filter_country_by_sp`) enforcing country-level row access.
-- MAGIC 4. **Column Mask** (`fn_mask_coordinates`) hiding exact coordinate decimals for the Service Principal.
-- MAGIC 5. **`SHOW GRANTS` & Verification Queries** comparing Admin vs. Service Principal visibility.

-- COMMAND ----------

CREATE WIDGET TEXT catalog_name DEFAULT 'meteo_project';
CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';
CREATE WIDGET TEXT sp_client_id DEFAULT '349a8f77-eb90-4736-a017-a9f89add7d57';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Apply Sensitivity Tags on Geospatial Columns

-- COMMAND ----------

ALTER TABLE dim_location
  ALTER COLUMN latitude SET TAGS ('sensitivity' = 'pii_geo', 'classification' = 'restricted');

ALTER TABLE dim_location
  ALTER COLUMN longitude SET TAGS ('sensitivity' = 'pii_geo', 'classification' = 'restricted');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Create Access Mapping Table for Service Principal

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS country_access_mapping (
  principal STRING NOT NULL COMMENT 'Entra/Databricks Principal (user email or Service Principal Application ID)',
  allowed_country STRING NOT NULL COMMENT 'Country name permitted for row-level access',
  created_at TIMESTAMP COMMENT 'Timestamp when the mapping entry was created'
)
COMMENT 'Row-level security mapping table for Unity Catalog governance';

MERGE INTO country_access_mapping AS target
USING (
  SELECT :sp_client_id AS principal, 'Costa Rica' AS allowed_country
) AS src
ON target.principal = src.principal AND target.allowed_country = src.allowed_country
WHEN NOT MATCHED THEN
  INSERT (principal, allowed_country, created_at) VALUES (src.principal, src.allowed_country, current_timestamp());

SELECT * FROM country_access_mapping;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. Create & Attach Row Filter (`Costa Rica` only for Service Principal)

-- COMMAND ----------

CREATE OR REPLACE FUNCTION fn_filter_country_by_sp(country_col STRING)
RETURNS BOOLEAN
COMMENT 'Restricts mapped principals (e.g., Service Principal Meteo-project) to their assigned country; unmapped admins see all rows.'
RETURN (
  NOT EXISTS (
    SELECT 1
    FROM country_access_mapping m
    WHERE m.principal = current_user()
  )
  OR EXISTS (
    SELECT 1
    FROM country_access_mapping m
    WHERE m.principal = current_user()
      AND m.allowed_country = country_col
  )
);

ALTER TABLE dim_location
  SET ROW FILTER fn_filter_country_by_sp ON (country);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Create & Attach Column Mask (Hide Exact Coordinate Decimals for Service Principal)

-- COMMAND ----------

CREATE OR REPLACE FUNCTION fn_mask_coordinates(coord DOUBLE)
RETURNS DOUBLE
COMMENT 'Masks exact coordinate decimals (rounds to nearest integer degree) for Service Principal Meteo-project.'
RETURN CASE
  WHEN current_user() = '349a8f77-eb90-4736-a017-a9f89add7d57' THEN ROUND(coord, 0)
  ELSE coord
END;

ALTER TABLE dim_location
  ALTER COLUMN latitude SET MASK fn_mask_coordinates;

ALTER TABLE dim_location
  ALTER COLUMN longitude SET MASK fn_mask_coordinates;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Audit Permissions (`SHOW GRANTS`)

-- COMMAND ----------

SHOW GRANTS ON CATALOG IDENTIFIER(:catalog_name);

-- COMMAND ----------

SHOW GRANTS ON SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

SHOW GRANTS ON TABLE dim_location;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 6. Verification Queries (Admin vs. Service Principal View)
-- MAGIC - **Admin (`dev` profile):** Sees all 6 LATAM countries with full-precision coordinates.
-- MAGIC - **Service Principal (`prod` profile / `run_as`):** Sees only `Costa Rica` (`San José`) with rounded coordinates (`latitude = 10.0`, `longitude = -84.0`).

-- COMMAND ----------

SELECT
  current_user() AS executing_principal,
  location_id,
  city_name,
  country,
  latitude,
  longitude,
  timezone
FROM dim_location
ORDER BY country, city_name;

-- COMMAND ----------

SELECT
  current_user() AS executing_principal,
  l.country,
  l.city_name,
  COUNT(f.weather_event_id) AS hourly_records,
  ROUND(AVG(f.temperature_2m), 2) AS avg_temp_c,
  ROUND(MAX(f.wind_speed_10m), 2) AS max_wind_kmh
FROM fact_weather_hourly f
INNER JOIN dim_location l
  ON f.location_id = l.location_id
INNER JOIN dim_date d
  ON f.date_key = d.date_key
GROUP BY l.country, l.city_name
ORDER BY l.country, l.city_name;
