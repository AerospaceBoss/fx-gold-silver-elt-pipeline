USE ROLE accountadmin;
USE DATABASE commerce_pipeline_db;
USE SCHEMA raw;

-- File format: header row is skipped, columns are loaded by position
CREATE OR REPLACE FILE FORMAT raw.my_csv_format
  TYPE = CSV
  SKIP_HEADER = 1
  FIELD_OPTIONALLY_ENCLOSED_BY = '"'
  ERROR_ON_COLUMN_COUNT_MISMATCH = FALSE;

-- Table creation (with ingested_at column)
CREATE TABLE IF NOT EXISTS raw.exchange_rate (
    date DATE,
    base VARCHAR(10),
    quote VARCHAR(10),
    rate NUMBER(38,15),
    ingested_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS raw.gold_prices (
    date DATE,
    max_price NUMBER(38,15),
    ingested_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

CREATE TABLE IF NOT EXISTS raw.silver_prices (
    date DATE,
    max_price NUMBER(38,15),
    ingested_at TIMESTAMP_LTZ DEFAULT CURRENT_TIMESTAMP()
);

-- Warehouse creation
CREATE WAREHOUSE IF NOT EXISTS ingestion_wh
  WAREHOUSE_SIZE = 'XSMALL'
  WAREHOUSE_TYPE = 'STANDARD'
  AUTO_SUSPEND = 60
  AUTO_RESUME = TRUE;

USE WAREHOUSE ingestion_wh;

-- Load exchange_rate: CSV columns = date, base, quote, rate
COPY INTO raw.exchange_rate (date, base, quote, rate, ingested_at)
FROM (
    SELECT $1::DATE, $2, $3, $4::NUMBER(38,15), METADATA$START_SCAN_TIME
    FROM @commerce_pipeline_db.raw.currency_data_stage/exchange_rate_folder/
)
FILE_FORMAT = (FORMAT_NAME = 'commerce_pipeline_db.raw.my_csv_format');

-- Load gold_prices: CSV columns = date, max_price
COPY INTO raw.gold_prices (date, max_price, ingested_at)
FROM (
    SELECT $1::DATE, $2::NUMBER(38,15), METADATA$START_SCAN_TIME
    FROM @commerce_pipeline_db.raw.currency_data_stage/gold_prices_folder/
)
FILE_FORMAT = (FORMAT_NAME = 'commerce_pipeline_db.raw.my_csv_format');

-- Load silver_prices: CSV columns = date, max_price
COPY INTO raw.silver_prices (date, max_price, ingested_at)
FROM (
    SELECT $1::DATE, $2::NUMBER(38,15), METADATA$START_SCAN_TIME
    FROM @commerce_pipeline_db.raw.currency_data_stage/silver_prices_folder/
)
FILE_FORMAT = (FORMAT_NAME = 'commerce_pipeline_db.raw.my_csv_format');

ALTER WAREHOUSE ingestion_wh SUSPEND;
