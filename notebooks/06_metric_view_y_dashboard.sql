-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 06 · Capa semántica: Metric View sobre Gold
-- MAGIC
-- MAGIC Crea (o re-crea) la **metric view de Unity Catalog** `mv_weather_metrics`, la capa semántica de consumo del proyecto: define dimensiones y medidas reutilizables sobre el star schema Gold (`fact_weather_hourly` × `dim_location` × `dim_date`) con joins `many_to_one` y `rely` (cardinalidad verificada), y valida las medidas con `MEASURE()`.
-- MAGIC
-- MAGIC - La definición canónica vive en `src/metric_view.sql` (dev).
-- MAGIC - Este notebook la crea en el esquema elegido con el widget `target_schema` (dev o prod), para que la 5ª tarea del job la mantenga en cada corrida.
-- MAGIC - Después de cada `CREATE OR REPLACE` re-aplica `GRANT SELECT` al Service Principal (un reemplazo pierde los grants previos).
-- MAGIC - En prod la tarea corre como el SP (run_as del job): la vista queda propiedad del SP; los consumidores no mapeados (el usuario, el dashboard) la leen completa.
-- MAGIC
-- MAGIC **Orden en el job:** depende de `observability_and_optimization` (necesita las tablas gold ya construidas).

-- COMMAND ----------

CREATE WIDGET TEXT target_schema DEFAULT 'meteo_project_dev';
CREATE WIDGET TEXT sp_app_id DEFAULT '349a8f77-eb90-4736-a017-a9f89add7d57';

-- COMMAND ----------

CREATE OR REPLACE VIEW meteo_project.${target_schema}.mv_weather_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: meteo_project.${target_schema}.fact_weather_hourly
comment: >
  Capa semantica de consumo del star schema Gold del proyecto Meteo:
  metricas climaticas por ciudad, pais, region y fecha. Fuente: fact_weather_hourly
  (una fila por ciudad por hora) enriquecida con las dimensiones dim_location y dim_date.
joins:
  - name: dim_location
    source: meteo_project.${target_schema}.dim_location
    on: source.location_id = dim_location.location_id
    cardinality: many_to_one
    rely:
      at_most_one_match: true
  - name: dim_date
    source: meteo_project.${target_schema}.dim_date
    on: source.date_key = dim_date.date_key
    cardinality: many_to_one
    rely:
      at_most_one_match: true
dimensions:
  - name: ciudad
    expr: dim_location.city_name
    display_name: Ciudad
    comment: Capital medida (dimension de dim_location)
    synonyms: [city, capital, ciudad]
  - name: pais
    expr: dim_location.country
    display_name: País
    comment: País de la ciudad medida
    synonyms: [country, pais]
  - name: region
    expr: dim_location.region
    display_name: Región
    comment: Región o provincia de la ciudad
    synonyms: [region, estado, provincia]
  - name: fecha
    expr: dim_date.full_date
    display_name: Fecha
    comment: Fecha calendario del pronóstico (dim_date)
    format:
      type: date
      date_format: year_month_day
    synonyms: [date, dia, fecha]
  - name: dia_semana
    expr: dim_date.day_name
    display_name: Día de la semana
    comment: Nombre del día de la semana
    synonyms: [day of week, dia]
  - name: es_fin_de_semana
    expr: dim_date.is_weekend
    display_name: ¿Es fin de semana?
    comment: true si la fecha cae sábado o domingo
  - name: hora_del_dia
    expr: event_hour
    display_name: Hora del día
    comment: Hora (0-23) del pronóstico horario
    synonyms: [hour, hora]
measures:
  - name: temperatura_promedio
    expr: AVG(temperature_2m)
    display_name: Temperatura promedio (°C)
    comment: Temperatura media a 2 m del suelo en grados Celsius
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms: [avg temperature, temperatura media]
  - name: temperatura_maxima
    expr: MAX(temperature_2m)
    display_name: Temperatura máxima (°C)
    comment: Temperatura máxima registrada en el grupo
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms: [max temperature, temperatura max]
  - name: temperatura_minima
    expr: MIN(temperature_2m)
    display_name: Temperatura mínima (°C)
    comment: Temperatura mínima registrada en el grupo
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms: [min temperature, temperatura min]
  - name: humedad_promedio
    expr: AVG(relative_humidity_2m)
    display_name: Humedad relativa promedio (%)
    comment: Humedad relativa media a 2 m (0-100)
    format:
      type: number
      decimal_places:
        type: exact
        places: 1
    synonyms: [humidity, humedad relativa]
  - name: precipitacion_total
    expr: SUM(precipitation)
    display_name: Precipitación total (mm)
    comment: Suma de precipitación acumulada en milímetros
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms: [rain, lluvia, precipitacion]
  - name: viento_promedio
    expr: AVG(wind_speed_10m)
    display_name: Viento promedio (km/h)
    comment: Velocidad media del viento a 10 m
    format:
      type: number
      decimal_places:
        type: exact
        places: 2
    synonyms: [wind, velocidad del viento]
  - name: total_observaciones
    expr: COUNT(1)
    display_name: Observaciones
    comment: Cantidad de filas horarias del hecho en el grupo
    synonyms: [count, registros]
$$;

-- COMMAND ----------

-- Re-aplicar los grants tras el CREATE OR REPLACE (un reemplazo pierde los grants previos).
-- Los UUID/email van literales (sin ${...}) porque la sustitución de widgets de Databricks
-- no ocurre dentro de identificadores entre backticks — misma lección de 04a.
-- SP: lector operativo (run_as del job en prod). Usuario: consumidor del dashboard.
GRANT SELECT ON VIEW meteo_project.${target_schema}.mv_weather_metrics
TO `349a8f77-eb90-4736-a017-a9f89add7d57`;

GRANT SELECT ON VIEW meteo_project.${target_schema}.mv_weather_metrics
TO `jdbc3002@gmail.com`;

SHOW GRANTS ON VIEW meteo_project.${target_schema}.mv_weather_metrics;

-- COMMAND ----------

-- Validación de la capa semántica: medidas vía MEASURE() agrupadas por la dimensión ciudad.
-- Referencia (fact directo): SJO 22.08 · Panamá 27.28 · Lima 25.83 · Santiago 19.41 · Bogotá 16.16 · CDMX 15.03 °C
SELECT
  ciudad,
  MEASURE(temperatura_promedio) AS temp_promedio,
  MEASURE(temperatura_maxima)   AS temp_maxima,
  MEASURE(humedad_promedio)     AS humedad,
  MEASURE(precipitacion_total)  AS precipitacion_mm,
  MEASURE(total_observaciones)  AS observaciones
FROM meteo_project.${target_schema}.mv_weather_metrics
GROUP BY ciudad
ORDER BY temp_promedio DESC;
