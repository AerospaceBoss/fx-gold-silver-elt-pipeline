CREATE DATABASE IF NOT EXISTS commerce_pipeline_db;
CREATE SCHEMA IF NOT EXISTS commerce_pipeline_db.RAW;

CREATE OR REPLACE STAGE commerce_pipeline_db.RAW.currency_data_stage
  URL = 'azure://omarblobaccount.blob.core.windows.net/maritime-project-container/'
  CREDENTIALS = (AZURE_SAS_TOKEN = 'sv=...&sig=...');  -- Remove leading ?

CREATE OR REPLACE FILE FORMAT commerce_pipeline_db.RAW.my_csv_format
  TYPE = CSV
  FIELD_DELIMITER = ','
  SKIP_HEADER = 1;

-- List files
LS @commerce_pipeline_db.RAW.currency_data_stage;
