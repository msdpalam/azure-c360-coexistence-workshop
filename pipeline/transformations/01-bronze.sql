-- =============================================================================
-- BRONZE: raw source data, ingested incrementally.
-- Adapted from dbdemos 'lakehouse-retail-c360' (c) Databricks, Inc. (DB license).
-- Pipeline configuration (set by notebook 02):
--   c360.landing        /Volumes/<catalog>/retail/landing   (UC volume — Free Edition; ADLS Gen2 via UC external location on the Azure branch)
--   c360.orders_source  <catalog>.retail.orders_raw         (ERP snapshot, notebook 01)
-- =============================================================================

-- App events (CSV) landing in the UC volume (app/events/), read in place with Auto Loader.
-- (Azure branch: the same files land in ADLS Gen2.) Only NEW files are processed on each update.
CREATE OR REFRESH STREAMING TABLE churn_app_events (
  CONSTRAINT correct_schema EXPECT (_rescued_data IS NULL)
)
COMMENT "Application events and sessions (source: UC volume app/events)"
AS SELECT * FROM STREAM read_files('${c360.landing}/app/events', format => 'csv', header => true, inferColumnTypes => true);

-- CRM customer export (JSON) landing in the UC volume (crm/users/).
-- (Azure branch: ADLS Gen2 crm/users.)
CREATE OR REFRESH STREAMING TABLE churn_users_bronze (
  CONSTRAINT correct_schema EXPECT (_rescued_data IS NULL)
)
COMMENT "Raw CRM users (source: UC volume crm/users), ingested incrementally with Auto Loader"
AS SELECT * FROM STREAM read_files('${c360.landing}/crm/users', format => 'json', inferColumnTypes => true);

-- ERP orders (snapshot orders_raw from notebook 01 — Azure SQL via Lakehouse Federation on the Azure branch).
CREATE OR REFRESH MATERIALIZED VIEW churn_orders_bronze
COMMENT "Raw ERP orders (source: ERP snapshot, notebook 01)"
AS SELECT * FROM ${c360.orders_source};
