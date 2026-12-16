-- ============================================================================
-- Metric View (capa semantica de consumo) sobre el star schema Gold
-- Proyecto Meteo — Open-Meteo LATAM
--
-- Consumo: fact_weather_hourly x dim_location x dim_date
-- Grano del hecho: una fila por ciudad por hora (location_id x event_timestamp)
--
-- Cardinalidad verificada con datos (requisito para rely):
--   dim_location.location_id unico (6 filas) — PK pk_dim_location
--   dim_date.date_key unico (2 filas)        — PK pk_dim_date
--
-- Este archivo es la definicion canonica (apunta a dev). El notebook
-- notebooks/06_metric_view_y_dashboard.sql la crea en el esquema elegido
-- (widget target_schema: dev o prod) y re-aplica grants al Service Principal.
-- ============================================================================
CREATE OR REPLACE VIEW meteo_project.meteo_project_dev.mv_weather_metrics
WITH METRICS
LANGUAGE YAML
AS $$
version: 1.1
source: meteo_project.meteo_project_dev.fact_weather_hourly
comment: >
  Capa semantica de consumo del star schema Gold del proyecto Meteo:
  metricas climaticas por ciudad, pais, region y fecha. Fuente: fact_weather_hourly
  (una fila por ciudad por hora) enriquecida con las dimensiones dim_location y dim_date.
joins:
  - name: dim_location
    source: meteo_project.meteo_project_dev.dim_location
    on: source.location_id = dim_location.location_id
    cardinality: many_to_one
    rely:
      at_most_one_match: true
  - name: dim_date
    source: meteo_project.meteo_project_dev.dim_date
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
$$