-- =============================================================================
-- Lakeflow Spark Declarative Pipeline: Open-Meteo Medallion Architecture
-- Target: ${catalog_name}.${target_schema}
-- =============================================================================

-- -----------------------------------------------------------------------------
-- 1. BRONZE LAYER: Incremental Ingestion from Unity Catalog Landing Volume
-- -----------------------------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE bronze_weather_raw (
  CONSTRAINT valid_raw_payload EXPECT (hourly IS NOT NULL)
)
COMMENT "Raw Open-Meteo hourly weather payloads ingested incrementally from UC Volume"
TBLPROPERTIES (
  "quality" = "bronze",
  "pipelines.autoOptimize.managed" = "true"
)
AS
SELECT
  city_id,
  city_name,
  country,
  TRY_CAST(extracted_at AS TIMESTAMP) AS extracted_at,
  CAST(latitude AS DOUBLE) AS latitude,
  CAST(longitude AS DOUBLE) AS longitude,
  CAST(elevation AS DOUBLE) AS elevation,
  timezone,
  hourly,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/meteo_project/landing/open_meteo/',
  format => 'json',
  pathGlobFilter => 'weather_*.json',
  schema => 'city_id STRING, city_name STRING, country STRING, extracted_at STRING, latitude DOUBLE, longitude DOUBLE, elevation DOUBLE, timezone STRING, hourly STRUCT<time: ARRAY<STRING>, temperature_2m: ARRAY<DOUBLE>, relative_humidity_2m: ARRAY<DOUBLE>, precipitation: ARRAY<DOUBLE>, wind_speed_10m: ARRAY<DOUBLE>>'
);

CREATE OR REFRESH STREAMING TABLE bronze_locations_raw (
  CONSTRAINT valid_raw_location EXPECT (city_id IS NOT NULL)
)
COMMENT "Raw city master metadata ingested incrementally from locations_master.json"
TBLPROPERTIES (
  "quality" = "bronze",
  "pipelines.autoOptimize.managed" = "true"
)
AS
SELECT
  city_id,
  city_name,
  country,
  country_code,
  CAST(latitude AS DOUBLE) AS latitude,
  CAST(longitude AS DOUBLE) AS longitude,
  timezone,
  region,
  TRY_CAST(updated_at AS TIMESTAMP) AS updated_at,
  _metadata.file_path AS source_file,
  current_timestamp() AS ingested_at
FROM STREAM read_files(
  '/Volumes/meteo_project/landing/open_meteo/',
  format => 'json',
  pathGlobFilter => 'locations_master*.json',
  schema => 'city_id STRING, city_name STRING, country STRING, country_code STRING, latitude DOUBLE, longitude DOUBLE, timezone STRING, region STRING, updated_at STRING'
);

-- -----------------------------------------------------------------------------
-- 2. GOLD DIMENSION (Location): Streaming Table via APPLY CHANGES (Deduplicated)
--    Created as a real Delta table so UC Row Filters & Column Masks apply.
-- -----------------------------------------------------------------------------

CREATE OR REFRESH STREAMING TABLE dim_location (
  location_id STRING NOT NULL,
  city_id STRING,
  city_name STRING,
  country STRING,
  country_code STRING,
  region STRING,
  latitude DOUBLE,
  longitude DOUBLE,
  timezone STRING,
  updated_at TIMESTAMP,
  CONSTRAINT pk_location_not_null EXPECT (location_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_coordinates EXPECT (latitude BETWEEN -90.0 AND 90.0 AND longitude BETWEEN -180.0 AND 180.0) ON VIOLATION DROP ROW,
  CONSTRAINT pk_dim_location PRIMARY KEY (location_id) RELY
)
COMMENT "Gold Location Dimension (PK: location_id). Governs geospatial & country-level filtering."
TBLPROPERTIES (
  "quality" = "gold",
  "delta.enableChangeDataFeed" = "true"
);

CREATE TEMPORARY STREAMING LIVE VIEW v_locations_prepared AS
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
FROM STREAM(bronze_locations_raw)
WHERE city_id IS NOT NULL;

APPLY CHANGES INTO LIVE.dim_location
FROM STREAM(LIVE.v_locations_prepared)
KEYS (location_id)
SEQUENCE BY updated_at
STORED AS SCD TYPE 1;

-- -----------------------------------------------------------------------------
-- 3. SILVER LAYER: Flattened, Cleaned & Enriched Hourly Weather (Materialized View)
--    Materialized view so deduplication by business key (city_id, event_timestamp)
--    is deterministic over the full dataset: keeps the latest extracted_at per key.
-- -----------------------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW silver_weather_clean (
  CONSTRAINT valid_city_id EXPECT (city_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_event_timestamp EXPECT (event_timestamp IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_temperature_warn EXPECT (temperature_2m BETWEEN -60.0 AND 60.0),
  CONSTRAINT valid_humidity_warn EXPECT (relative_humidity_2m BETWEEN 0.0 AND 100.0)
)
COMMENT "Flattened, typed hourly weather observations joined with location metadata"
TBLPROPERTIES (
  "quality" = "silver"
)
AS
WITH exploded_weather AS (
  SELECT
    w.city_id,
    w.extracted_at,
    w.source_file,
    w.ingested_at,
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
)
SELECT
  e.city_id,
  l.city_name,
  l.country,
  l.country_code,
  l.region,
  l.latitude,
  l.longitude,
  l.timezone,
  TRY_CAST(e.obs.time AS TIMESTAMP) AS event_timestamp,
  COALESCE(CAST(e.obs.temperature_2m AS DOUBLE), 0.0) AS temperature_2m,
  COALESCE(CAST(e.obs.relative_humidity_2m AS DOUBLE), 0.0) AS relative_humidity_2m,
  COALESCE(CAST(e.obs.precipitation AS DOUBLE), 0.0) AS precipitation,
  COALESCE(CAST(e.obs.wind_speed_10m AS DOUBLE), 0.0) AS wind_speed_10m,
  e.extracted_at,
  e.source_file,
  e.ingested_at
FROM exploded_weather e
LEFT JOIN dim_location l
  ON e.city_id = l.city_id
QUALIFY ROW_NUMBER() OVER (PARTITION BY e.city_id, TRY_CAST(e.obs.time AS TIMESTAMP) ORDER BY e.extracted_at DESC) = 1;

-- -----------------------------------------------------------------------------
-- 4. GOLD LAYER: Date Dimension & Fact Table (Star Schema)
-- -----------------------------------------------------------------------------

CREATE OR REFRESH MATERIALIZED VIEW dim_date (
  date_key INT NOT NULL,
  full_date DATE,
  year INT,
  quarter INT,
  month INT,
  month_name STRING,
  day INT,
  day_of_week INT,
  day_name STRING,
  is_weekend BOOLEAN,
  CONSTRAINT pk_date_not_null EXPECT (date_key IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT pk_dim_date PRIMARY KEY (date_key) RELY
)
COMMENT "Gold Date Dimension (PK: date_key in YYYYMMDD format)"
TBLPROPERTIES (
  "quality" = "gold"
)
AS
SELECT DISTINCT
  CAST(DATE_FORMAT(CAST(event_timestamp AS DATE), 'yyyyMMdd') AS INT) AS date_key,
  CAST(event_timestamp AS DATE) AS full_date,
  YEAR(event_timestamp) AS year,
  QUARTER(event_timestamp) AS quarter,
  MONTH(event_timestamp) AS month,
  DATE_FORMAT(event_timestamp, 'MMMM') AS month_name,
  DAY(event_timestamp) AS day,
  DAYOFWEEK(event_timestamp) AS day_of_week,
  DATE_FORMAT(event_timestamp, 'EEEE') AS day_name,
  CASE WHEN DAYOFWEEK(event_timestamp) IN (1, 7) THEN TRUE ELSE FALSE END AS is_weekend
FROM silver_weather_clean
WHERE event_timestamp IS NOT NULL;

CREATE OR REFRESH MATERIALIZED VIEW fact_weather_hourly (
  weather_event_id STRING NOT NULL,
  location_id STRING NOT NULL,
  date_key INT NOT NULL,
  event_timestamp TIMESTAMP,
  event_hour INT,
  temperature_2m DOUBLE,
  relative_humidity_2m DOUBLE,
  precipitation DOUBLE,
  wind_speed_10m DOUBLE,
  extracted_at TIMESTAMP,
  source_file STRING,
  CONSTRAINT pk_weather_event_id EXPECT (weather_event_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT fk_location_id EXPECT (location_id IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT fk_date_key EXPECT (date_key IS NOT NULL) ON VIOLATION DROP ROW,
  CONSTRAINT valid_temperature_range EXPECT (temperature_2m BETWEEN -60.0 AND 60.0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_humidity_range EXPECT (relative_humidity_2m BETWEEN 0.0 AND 100.0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_precipitation EXPECT (precipitation >= 0.0) ON VIOLATION DROP ROW,
  CONSTRAINT valid_wind_speed EXPECT (wind_speed_10m >= 0.0) ON VIOLATION DROP ROW,
  CONSTRAINT pk_fact_weather_hourly PRIMARY KEY (weather_event_id) RELY,
  CONSTRAINT fk_fact_location FOREIGN KEY (location_id) REFERENCES dim_location (location_id) RELY,
  CONSTRAINT fk_fact_date FOREIGN KEY (date_key) REFERENCES dim_date (date_key) RELY
)
COMMENT "Gold Fact Table: Hourly weather observations with strict data quality enforcement (star schema: FKs to dim_location and dim_date)"
CLUSTER BY (location_id, date_key)
TBLPROPERTIES (
  "quality" = "gold"
)
AS
SELECT
  SHA2(CONCAT_WS('|', s.city_id, DATE_FORMAT(s.event_timestamp, 'yyyy-MM-dd HH:mm:ss')), 256) AS weather_event_id,
  dl.location_id,
  CAST(DATE_FORMAT(CAST(s.event_timestamp AS DATE), 'yyyyMMdd') AS INT) AS date_key,
  s.event_timestamp,
  HOUR(s.event_timestamp) AS event_hour,
  s.temperature_2m,
  s.relative_humidity_2m,
  s.precipitation,
  s.wind_speed_10m,
  s.extracted_at,
  s.source_file
FROM silver_weather_clean s
INNER JOIN dim_location dl
  ON s.city_id = dl.city_id;
