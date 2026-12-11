-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 03 — Métricas Silver & Validación del Star Schema
-- MAGIC
-- MAGIC Este notebook valida las capas Silver y Gold del pipeline Meteo y declara la integridad formal del modelo estrella:
-- MAGIC 1. **(V1)** Evidencia de la carga incremental por lotes en `bronze_weather_raw` (conteo por `source_file`).
-- MAGIC 2. **(V2)** Comparación de conteo de filas y nulos antes vs. después de la limpieza en `silver_weather_clean`.
-- MAGIC 3. **(Opcional 06)** Documentación del grano de `fact_weather_hourly`, constraints `NOT NULL` + PK/FK `RELY` sobre `dim_location`, `dim_date` y `fact_weather_hourly`, y consulta analítica cruzando la tabla de hechos con ambas dimensiones.
-- MAGIC
-- MAGIC **Orden de ejecución:** correr tras un update exitoso del pipeline Lakeflow (`meteo_project_pipeline`). Los constraints de integridad se declaran en línea en `src/pipeline_dlt.sql`, por lo que se re-establecen automáticamente cada vez que el pipeline recrea las tablas; este notebook valida los datos y evidencia los constraints.

-- COMMAND ----------

CREATE WIDGET TEXT catalog_name DEFAULT 'meteo_project';
CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. (V1) Carga incremental por lotes en Bronze
-- MAGIC
-- MAGIC `bronze_weather_raw` es una STREAMING TABLE que ingiere con Auto Loader (`STREAM read_files(...)`, `pathGlobFilter => 'weather_*.json'`) cada archivo del volume de landing. La columna `source_file` (lineage de `_metadata.file_path`) evidencia cuántas filas aportó cada lote: batch 1 (San José, Ciudad de Panamá, Bogotá), batch 2 (Ciudad de México, Lima, Santiago) y el archivo con la fila mala inyectada para pruebas de calidad de datos.

-- COMMAND ----------

SELECT
  source_file,
  COUNT(*) AS filas_raw,
  COUNT(DISTINCT city_id) AS ciudades,
  SUM(CASE WHEN city_id IS NULL THEN 1 ELSE 0 END) AS city_id_nulos,
  MIN(extracted_at) AS extraccion_min,
  MAX(extracted_at) AS extraccion_max
FROM bronze_weather_raw
GROUP BY source_file
ORDER BY filas_raw DESC, source_file;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. (V2) Antes vs. después de la limpieza en Silver
-- MAGIC
-- MAGIC La vista "antes" re-explota los payloads horarios de Bronze (`ARRAYS_ZIP` + `EXPLODE`) sin ninguna regla de calidad. La vista "después" es `silver_weather_clean`, donde las expectations `ON VIOLATION DROP ROW` eliminan filas sin `city_id` o sin `event_timestamp`, y las métricas se normalizan con `TRY_CAST` y `COALESCE`.

-- COMMAND ----------

WITH raw_exploded AS (
  SELECT
    w.city_id,
    w.extracted_at,
    EXPLODE(
      ARRAYS_ZIP(
        w.hourly.time,
        w.hourly.temperature_2m,
        w.hourly.relative_humidity_2m,
        w.hourly.precipitation,
        w.hourly.wind_speed_10m
      )
    ) AS obs
  FROM bronze_weather_raw w
  WHERE w.hourly IS NOT NULL
)
SELECT 'Antes (Bronze explotado)' AS momento,
       COUNT(*) AS filas,
       SUM(CASE WHEN city_id IS NULL THEN 1 ELSE 0 END) AS city_id_nulos,
       SUM(CASE WHEN obs.time IS NULL THEN 1 ELSE 0 END) AS hora_nulos,
       SUM(CASE WHEN obs.temperature_2m IS NULL THEN 1 ELSE 0 END) AS temperatura_nulos,
       SUM(CASE WHEN obs.precipitation IS NULL THEN 1 ELSE 0 END) AS precipitacion_nulos
FROM raw_exploded
UNION ALL
SELECT 'Después (silver_weather_clean)' AS momento,
       COUNT(*) AS filas,
       SUM(CASE WHEN city_id IS NULL THEN 1 ELSE 0 END) AS city_id_nulos,
       SUM(CASE WHEN event_timestamp IS NULL THEN 1 ELSE 0 END) AS hora_nulos,
       SUM(CASE WHEN temperature_2m IS NULL THEN 1 ELSE 0 END) AS temperatura_nulos,
       SUM(CASE WHEN precipitation IS NULL THEN 1 ELSE 0 END) AS precipitacion_nulos
FROM silver_weather_clean;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 3. (Opcional 06) Grano de `fact_weather_hourly`
-- MAGIC
-- MAGIC **Grano declarado:** 1 fila por ciudad (`location_id`) y hora pronosticada en UTC (`event_timestamp`). La clave natural `(location_id, event_timestamp)` determina `weather_event_id` (SHA-256 de esa clave), por lo que el conteo de filas debe igualar al conteo de claves distintas; cualquier diferencia evidenciaría duplicados por re-extracción de la misma ciudad y hora.

-- COMMAND ----------

SELECT
  COUNT(*) AS filas_fact,
  COUNT(DISTINCT location_id) AS ciudades,
  COUNT(DISTINCT event_timestamp) AS horas_utc_distintas,
  COUNT(DISTINCT weather_event_id) AS claves_pk_distintas,
  COUNT(*) - COUNT(DISTINCT weather_event_id) AS duplicados_pk,
  COUNT(*) - COUNT(DISTINCT CONCAT(location_id, '|', CAST(event_timestamp AS STRING))) AS violaciones_grano
FROM fact_weather_hourly;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ### Constraints formales de integridad (`NOT NULL` + PK/FK `RELY`)
-- MAGIC
-- MAGIC Los constraints PK/FK en Delta Lake y Unity Catalog son informativos (no bloquean escrituras): `RELY` le indica al optimizador que puede usarlos para reescrituras de queries.
-- MAGIC
-- MAGIC **Decisión de diseño (validada en la plataforma):** las sentencias `ALTER TABLE ... ALTER COLUMN ... SET NOT NULL` y `ALTER TABLE ... ADD CONSTRAINT ... RELY` NO son soportadas sobre tablas propiedad del pipeline Lakeflow — `dim_location` y `fact_weather_hourly` son streaming tables (`STREAMING_TABLE_OPERATION_NOT_ALLOWED.INVALID_ALTER`) y `dim_date` es una materialized view (`EXPECT_TABLE_NOT_VIEW.NO_ALTERNATIVE`, "... is a view"). Por ello los constraints se declaran **en línea** en `src/pipeline_dlt.sql` dentro de la especificación de columnas de cada dataset (`location_id STRING NOT NULL`, `CONSTRAINT pk_dim_location PRIMARY KEY (location_id) RELY`, `CONSTRAINT fk_fact_location FOREIGN KEY (location_id) REFERENCES dim_location (location_id) RELY`, etc.), y así sobreviven a cada recreación de las tablas. Las celdas siguientes validan los datos y luego evidencian los constraints declarados con `SHOW CREATE TABLE`.

-- COMMAND ----------

-- Evidencia: constraints declarados en línea en el pipeline (src/pipeline_dlt.sql)
SHOW CREATE TABLE dim_location;

-- COMMAND ----------

SHOW CREATE TABLE dim_date;

-- COMMAND ----------

SHOW CREATE TABLE fact_weather_hourly;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 4. (Opcional 06) Consulta analítica: hecho × ambas dimensiones
-- MAGIC
-- MAGIC Cruce de `fact_weather_hourly` con `dim_location` y `dim_date` para responder una pregunta de negocio: resumen horario de temperatura, precipitación acumulada y viento máximo por país, ciudad y mes.

-- COMMAND ----------

SELECT
  l.country,
  l.city_name,
  d.year,
  d.month_name,
  COUNT(f.weather_event_id) AS registros_horarios,
  ROUND(AVG(f.temperature_2m), 2) AS temperatura_prom_c,
  ROUND(SUM(f.precipitation), 2) AS precipitacion_total_mm,
  ROUND(MAX(f.wind_speed_10m), 2) AS viento_max_kmh
FROM fact_weather_hourly f
INNER JOIN dim_location l
  ON f.location_id = l.location_id
INNER JOIN dim_date d
  ON f.date_key = d.date_key
GROUP BY l.country, l.city_name, d.year, d.month_name
ORDER BY l.country, l.city_name, d.year, d.month_name;
