%sql

-- ============================================================================
-- File: 03_emp_dlt_medallion.sql
-- Folder: /Workspace/Users/aswini1234@gmail.com/databricks-jobs-etl-training/02_dlt_medallion_pipeline/
-- Target Catalog: Databricks_Jobs_ETL_training | Target Schema: 02_dlt_medallion
-- Source Volume: /Volumes/Databricks_Jobs_ETL_training/raw_test_files/landing_vol/02_dlt_medallion_pipeline/
-- ============================================================================
-- ----------------------------------------------------------------------------
-- 1. BRONZE STREAMING TABLE (Delta Table)
-- Incrementally reads only newly arrived CSV files from the isolated landing folder.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE bronze_employees_dlt
COMMENT 'Raw employee CSV records ingested incrementally via Auto Loader'
AS
SELECT
  emplid,
  name,
  TRY_CAST(age AS INT) AS age,
  UPPER(TRIM(sex)) AS sex,
  TRIM(country) AS country,
  _metadata.file_path AS _source_file,
  current_timestamp() AS _ingested_at
FROM STREAM read_files(
  '/Volumes/Databricks_Jobs_ETL_training/raw_test_files/landing_vol/02_dlt_medallion_pipeline/',
  format => 'csv',
  header => true
);

-- ----------------------------------------------------------------------------
-- 2A. QUARANTINE STREAMING TABLE (Delta Table)
-- Captures invalid rows failing emplid, age, or sex rules with a clear failure reason.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE quarantine_employees_dlt
COMMENT 'Invalid employee records quarantined for inspection'
AS
SELECT
  *,
  CASE
    WHEN emplid IS NULL OR TRIM(emplid) = '' THEN 'MISSING_EMPLID'
    WHEN age IS NULL OR age < 18 OR age > 100 THEN 'INVALID_AGE'
    WHEN sex IS NULL OR sex NOT IN ('M', 'F') THEN 'INVALID_SEX'
    ELSE 'UNKNOWN_ERROR'
  END AS quarantine_reason,
  current_timestamp() AS _quarantined_at
FROM STREAM(bronze_employees_dlt)
WHERE emplid IS NULL
   OR TRIM(emplid) = ''
   OR age IS NULL
   OR age < 18
   OR age > 100
   OR sex IS NULL
   OR sex NOT IN ('M', 'F');

-- ----------------------------------------------------------------------------
-- 2B. SILVER STAGING VIEW WITH DLT EXPECTATIONS
-- Enforces data quality constraints (tracks pass/fail metrics in UI & drops bad rows).
-- ----------------------------------------------------------------------------
CREATE OR REFRESH TEMPORARY STREAMING VIEW valid_employees_clean_v (
  CONSTRAINT valid_emplid EXPECT (emplid IS NOT NULL AND TRIM(emplid) <> '') ON VIOLATION DROP ROW,
  CONSTRAINT valid_age    EXPECT (age BETWEEN 18 AND 100)                     ON VIOLATION DROP ROW,
  CONSTRAINT valid_sex    EXPECT (sex IN ('M', 'F'))                          ON VIOLATION DROP ROW
)
AS
SELECT
  TRIM(emplid) AS emplid,
  TRIM(name) AS name,
  age,
  sex,
  COALESCE(NULLIF(country, ''), 'Unknown') AS country,
  _source_file,
  _ingested_at
FROM STREAM(bronze_employees_dlt);

-- ----------------------------------------------------------------------------
-- 2C. SILVER TARGET TABLE (Delta Table with SCD Type 1 Upsert / Deduplication)
-- Automatically inserts new employees and updates existing employees by emplid.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH STREAMING TABLE silver_employees_dlt
COMMENT 'Cleaned and deduplicated employee master table (SCD Type 1)';

APPLY CHANGES INTO silver_employees_dlt
FROM STREAM(valid_employees_clean_v)
KEYS (emplid)
SEQUENCE BY _ingested_at
COLUMNS * EXCEPT (_source_file, _ingested_at)
STORED AS SCD TYPE 1;

-- ----------------------------------------------------------------------------
-- 3. GOLD MATERIALIZED VIEW (Delta Table)
-- Automatically refreshes headcount and average age whenever Silver updates.
-- ----------------------------------------------------------------------------
CREATE OR REFRESH MATERIALIZED VIEW gold_employees_summary_dlt
COMMENT 'Aggregated employee headcount and average age by country and sex'
AS
SELECT
  country,
  sex,
  COUNT(*) AS employee_count,
  ROUND(AVG(age), 1) AS avg_age,
  current_timestamp() AS _refreshed_at
FROM silver_employees_dlt
GROUP BY country, sex;]
