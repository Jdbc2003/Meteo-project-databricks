-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04b — Validación del perfil de lectura del Service Principal
-- MAGIC
-- MAGIC Notebook de solo lectura que el job de orquestación ejecuta en producción con run_as el Service Principal Meteo-project. Evidencia el Opcional 02: qué ve el Service Principal tras la gobernanza aplicada por 04a.
-- MAGIC
-- MAGIC 1. SHOW GRANTS: privilegios reales del SP sobre el esquema (mínimo privilegio: USE + SELECT).
-- MAGIC 2. dim_location: el row filter deja pasar únicamente Costa Rica y el column mask redondea las coordenadas.
-- MAGIC 3. Consulta analítica fact_weather_hourly × dim_location × dim_date bajo las mismas restricciones.
-- MAGIC
-- MAGIC Nota de diseño: en producción el Service Principal es dueño de las tablas Gold (el pipeline corre con run_as el SP), por lo que la restricción efectiva del perfil de lectura es el row filter y el column mask, que sí aplican al dueño de la tabla (verificado empíricamente en dev). La gobernanza se re-aplica con 04a tras cada reconstrucción de tablas.

-- COMMAND ----------

CREATE WIDGET TEXT catalog_name DEFAULT 'meteo_project';
CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';

-- COMMAND ----------

USE CATALOG IDENTIFIER(:catalog_name);
USE SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 1. Auditoría de permisos (SHOW GRANTS)
-- MAGIC
-- MAGIC El Service Principal debe tener únicamente USE CATALOG, USE SCHEMA y SELECT sobre las tablas Gold y el mapeo; ninguna otra operación sobre el esquema.

-- COMMAND ----------

SHOW GRANTS ON SCHEMA IDENTIFIER(:target_schema);

-- COMMAND ----------

SHOW GRANTS ON TABLE dim_location;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## 2. Vista del Service Principal sobre dim_location (row filter + column mask)
-- MAGIC
-- MAGIC Con current_user() igual al Application ID del SP, el row filter fn_filter_country_by_sp solo deja pasar las filas de Costa Rica y el column mask fn_mask_coordinates redondea latitude y longitude al grado entero.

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

-- MAGIC %md
-- MAGIC ## 3. Consulta analítica fact × dimensiones con el perfil del SP

-- COMMAND ----------

SELECT
  current_user() AS executing_principal,
  l.country,
  l.city_name,
  COUNT(f.weather_event_id) AS hourly_records,
  ROUND(AVG(f.temperature_2m), 2) AS avg_temp_c,
  ROUND(MAX(f.wind_speed_10m), 2) AS max_wind_kmh
FROM fact_weather_hourly f
INNER JOIN dim_location l ON f.location_id = l.location_id
INNER JOIN dim_date d ON f.date_key = d.date_key
GROUP BY l.country, l.city_name
ORDER BY l.country, l.city_name;

-- COMMAND ----------

-- MAGIC %md
-- MAGIC ## Resultado esperado
-- MAGIC
-- MAGIC El Service Principal ve únicamente San José (Costa Rica) con coordenadas redondeadas (latitude 10, longitude -84) y únicamente los registros horarios de Costa Rica en la consulta analítica. El administrador, sin registro en el mapeo, ve las 6 ciudades con precisión completa.