-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04a — Configuración de Gobernanza (ejecución manual del administrador)
-- MAGIC
-- MAGIC Este notebook aplica la gobernanza fina de Unity Catalog sobre la capa Gold. Debe ejecutarlo manualmente un administrador (dueño del catálogo meteo_project), una vez por entorno y después de cada update del pipeline que reconstruya las tablas Gold. Queda fuera del job de orquestación porque el job de producción corre con el Service Principal Meteo-project (run_as del DAB) y este no puede auto-otorgarse privilegios.
-- MAGIC
-- MAGIC Configura:
-- MAGIC 0. dim_location como tabla Delta real, creada aquí fuera del pipeline (los row filters / column masks no aplican a materialized views, y el pipeline no debe leer tablas gobernadas). Data maestro: se refresca solo cuando cambia locations_master.
-- MAGIC 1. Tags de sensibilidad sobre las columnas geoespaciales de dim_location (C3).
-- MAGIC 2. Tabla de mapeo country_access_mapping que asigna países a principals (C3).
-- MAGIC 3. Row filter fn_filter_country_by_sp controlado por la tabla de mapeo (C3).
-- MAGIC 4. Column mask fn_mask_coordinates controlado por la tabla de mapeo (C3).
-- MAGIC 5. Grants de mínimo privilegio al Service Principal Meteo-project (Opcional 02): USE CATALOG, USE SCHEMA y SELECT únicamente sobre las 3 tablas Gold y la tabla de mapeo.

-- COMMAND ----------

CREATE WIDGET TEXT catalog_name DEFAULT 'meteo_project';
CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';
CREATE WIDGET TEXT sp_client_id DEFAULT '349a8f77-eb90-4736-a017-a9f89add7d57';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 0. Dimensión dim_location: tabla Delta real (fuera del pipeline)
-- MAGIC
-- MAGIC Se crea aquí (no en el pipeline SDP) como tabla Delta real con PK RELY, deduplicando locations_master por city_id (última versión por updated_at). Motivos: los row filters y column masks de Unity Catalog no se pueden aplicar sobre materialized views (ALTER TABLE los rechaza), y si el pipeline mantuviera esta tabla gobernada, su refresh la filtraría cuando el dueño del pipeline esté en el mapeo (verificado empíricamente). Tampoco se declaran CHECK constraints aquí porque UC no permite row filters sobre tablas con CHECKs; la calidad de coordenadas ya está cubierta en el pipeline. El pipeline nunca lee dim_location: silver enriquece desde bronze_locations_raw y fact toma location_id de silver.city_id; el FK del fact queda declarado (RELY). Es data maestro: se re-ejecuta esta sección solo cuando cambia locations_master.

-- COMMAND ----------

CREATE OR REPLACE TABLE dim_location (
  location_id STRING NOT NULL COMMENT 'PK: city_id',
  city_id STRING,
  city_name STRING,
  country STRING,
  country_code STRING,
  region STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  timezone STRING,
  updated_at TIMESTAMP,
  CONSTRAINT pk_dim_location PRIMARY KEY (location_id) RELY
)
COMMENT 'Gold Location Dimension (PK: location_id). Governs geospatial & country-level filtering. Master data maintained by the admin (notebook 04a), not by the pipeline.';

INSERT INTO dim_location
SELECT
  city_id AS location_id,
  city_id,
  city_name,
  country,
  country_code,
  region,
  latitude,
  longitude,
  timezone,
  updated_at
FROM bronze_locations_raw
WHERE city_id IS NOT NULL
QUALIFY ROW_NUMBER() OVER (PARTITION BY city_id ORDER BY updated_at DESC, ingested_at DESC) = 1;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Tags de sensibilidad sobre columnas geoespaciales
-- MAGIC
-- MAGIC Se etiquetan las coordenadas como datos geoespaciales sensibles (pii_geo / restricted) para documentar la sensibilidad de la dimensión de ubicaciones.

-- COMMAND ----------

ALTER TABLE dim_location
  ALTER COLUMN latitude SET TAGS ('sensitivity' = 'pii_geo', 'classification' = 'restricted');

ALTER TABLE dim_location
  ALTER COLUMN longitude SET TAGS ('sensitivity' = 'pii_geo', 'classification' = 'restricted');

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Tabla de mapeo de acceso por principal
-- MAGIC
-- MAGIC country_access_mapping define qué país puede ver cada principal. El MERGE registra al Service Principal Meteo-project con Costa Rica. El row filter y el column mask leen esta tabla, de modo que el control de acceso queda gobernado por datos y no por lógica fija en las funciones.

-- COMMAND ----------

CREATE TABLE IF NOT EXISTS country_access_mapping (
  principal STRING NOT NULL COMMENT 'Databricks Principal (user email or Service Principal Application ID)',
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
-- MAGIC ## 3. Row filter controlado por la tabla de mapeo
-- MAGIC
-- MAGIC fn_filter_country_by_sp deja ver únicamente el país asignado a cada principal presente en el mapeo; los principals sin registro (por ejemplo, el administrador) ven todas las filas.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION fn_filter_country_by_sp(country_col STRING)
RETURNS BOOLEAN
COMMENT 'Restricts mapped principals (e.g., Service Principal Meteo-project) to their assigned country; unmapped admins see all rows.'
RETURN (
  NOT EXISTS (
    SELECT 1 FROM country_access_mapping m WHERE m.principal = current_user()
  )
  OR EXISTS (
    SELECT 1 FROM country_access_mapping m
    WHERE m.principal = current_user() AND m.allowed_country = country_col
  )
);

ALTER TABLE dim_location SET ROW FILTER fn_filter_country_by_sp ON (country);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. Column mask controlado por la tabla de mapeo
-- MAGIC
-- MAGIC fn_mask_coordinates redondea las coordenadas al grado entero para cualquier principal presente en country_access_mapping (incluido el Service Principal); el resto ve la precisión completa. La máscara se aplica sobre latitude y longitude de dim_location.
-- MAGIC
-- MAGIC Nota: los filters y masks sí aplican al dueño de la tabla (verificado empíricamente en dev con el administrador dueño insertado en el mapeo: solo vio Costa Rica con coordenadas redondeadas), por lo que la evidencia del Opcional 02 funciona en producción aunque el Service Principal sea dueño de las tablas por el run_as del pipeline.

-- COMMAND ----------

CREATE OR REPLACE FUNCTION fn_mask_coordinates(coord DOUBLE)
RETURNS DOUBLE
COMMENT 'Masks exact coordinate decimals (rounds to nearest integer degree) for any principal present in country_access_mapping.'
RETURN CASE
  WHEN EXISTS (SELECT 1 FROM country_access_mapping m WHERE m.principal = current_user()) THEN ROUND(coord, 0)
  ELSE coord
END;

ALTER TABLE dim_location ALTER COLUMN latitude SET MASK fn_mask_coordinates;
ALTER TABLE dim_location ALTER COLUMN longitude SET MASK fn_mask_coordinates;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 5. Grants de mínimo privilegio al Service Principal (Opcional 02)
-- MAGIC
-- MAGIC Perfil de lectura de mínimo privilegio: el Service Principal recibe USE CATALOG y USE SCHEMA (necesarios para resolver los nombres) y SELECT únicamente sobre dim_location, dim_date, fact_weather_hourly y country_access_mapping (esta última es requerida porque el row filter y el column mask evalúan current_user contra el mapeo con los derechos del invocador). Sobre las capas Bronze y Silver el Service Principal sí recibe SELECT y MODIFY (bronze_weather_raw) únicamente porque las tareas 03 y 05 del job de orquestación corren con run_as el Service Principal y deben validar y optimizar esas capas. El Application ID se escribe literal en los GRANT porque la sustitución de widgets no aplica dentro de identificadores con backticks.

-- COMMAND ----------

GRANT USE CATALOG ON CATALOG IDENTIFIER(:catalog_name) TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT USE SCHEMA ON SCHEMA IDENTIFIER(:target_schema) TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE dim_location TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE dim_date TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE fact_weather_hourly TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE country_access_mapping TO `349a8f77-eb90-4736-a017-a9f89add7d57`;

-- Perfil operativo del job de orquestación: las tareas 03 (validación Silver/Gold)
-- y 05 (observabilidad / OPTIMIZE) corren con run_as el Service Principal y
-- necesitan lectura de Bronze/Silver, MODIFY para OPTIMIZE y las vistas
-- compartidas de system tables para la evidencia de auditoría.
GRANT SELECT ON TABLE bronze_weather_raw TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE bronze_locations_raw TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON TABLE silver_weather_clean TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT MODIFY ON TABLE bronze_weather_raw TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT USE CATALOG ON CATALOG workspace TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT USE SCHEMA ON SCHEMA workspace.default TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON VIEW workspace.default.vw_system_access_audit TO `349a8f77-eb90-4736-a017-a9f89add7d57`;
GRANT SELECT ON VIEW workspace.default.vw_system_job_run_timeline TO `349a8f77-eb90-4736-a017-a9f89add7d57`;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Resultado
-- MAGIC
-- MAGIC La gobernanza queda aplicada sobre las tablas Gold del entorno indicado por target_schema: tags de sensibilidad, mapeo, row filter, column mask y perfil de mínimo privilegio. El notebook 04b_validacion_lector_sp evidencia el efecto ejecutándose con el perfil del Service Principal.