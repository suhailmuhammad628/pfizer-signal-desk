-- ddl_star_schema.sql
-- Purpose: register the gold star schema on S3 as external tables, so it can be queried by name
-- Run:     spark-sql -f ddl_star_schema.sql    (on EMR; rerun on every new cluster, since the
--          Hive metastore is lost when the cluster terminates; the data on S3 is not)
-- Note:    external tables only point at S3; DROP TABLE removes the name, never the files

CREATE DATABASE IF NOT EXISTS pfizer_dw;
USE pfizer_dw;

-- ---------- facts ----------

-- grain: one drug x one reaction x one quarter
DROP TABLE IF EXISTS signal_quarter;
CREATE EXTERNAL TABLE signal_quarter (
    drug        STRING,
    reaction    STRING,
    a           BIGINT,
    b           BIGINT,
    c           BIGINT,
    d           BIGINT,
    n           BIGINT,
    prr         DOUBLE,
    ror         DOUBLE,
    se_log_ror  DOUBLE,
    chi2        DOUBLE,
    ror_lower   DOUBLE,
    ror_upper   DOUBLE,
    is_signal   BOOLEAN
)
PARTITIONED BY (year INT, quarter STRING)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/signal_quarter/';
MSCK REPAIR TABLE signal_quarter;   -- register the year/quarter folders as partitions

-- grain: one report x one suspect drug x one reaction (factless: the measure is the row count)
DROP TABLE IF EXISTS fact_report_reaction;
CREATE EXTERNAL TABLE fact_report_reaction (
    safetyreportid  STRING,
    date_key        DATE,
    drug            STRING,
    reaction        STRING,
    patient_key     STRING,
    reporter_key    STRING,
    seriousness_key STRING
)
PARTITIONED BY (year INT, quarter STRING)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/fact_report_reaction/';
MSCK REPAIR TABLE fact_report_reaction;

-- ---------- dimensions ----------

DROP TABLE IF EXISTS dim_date;
CREATE EXTERNAL TABLE dim_date (
    date_key  DATE,
    year      INT,
    quarter   STRING,
    month     INT
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_date/';

DROP TABLE IF EXISTS dim_drug;
CREATE EXTERNAL TABLE dim_drug (
    drug        STRING,
    brand       STRING,
    drug_class  STRING,
    is_pfizer   INT,
    in_scope    INT
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_drug/';

DROP TABLE IF EXISTS dim_reaction;
CREATE EXTERNAL TABLE dim_reaction (
    reaction  STRING
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_reaction/';

DROP TABLE IF EXISTS dim_patient;
CREATE EXTERNAL TABLE dim_patient (
    patient_key  STRING,
    age_group    STRING,
    sex          STRING
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_patient/';

DROP TABLE IF EXISTS dim_reporter;
CREATE EXTERNAL TABLE dim_reporter (
    reporter_key            STRING,
    reporter_type           STRING,
    is_health_professional  INT
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_reporter/';

DROP TABLE IF EXISTS dim_seriousness;
CREATE EXTERNAL TABLE dim_seriousness (
    seriousness_key  STRING,
    serious          INT,
    death            INT,
    lifethreatening  INT,
    hospitalization  INT,
    disabling        INT,
    congenital       INT,
    other            INT,
    most_severe      STRING
)
STORED AS PARQUET
LOCATION 's3://isom671-faers-gold-wes/gold/dim_seriousness/';

-- ---------- check: every table answers by name ----------
SELECT 'signal_quarter', COUNT(*) FROM signal_quarter
UNION ALL SELECT 'fact_report_reaction', COUNT(*) FROM fact_report_reaction
UNION ALL SELECT 'dim_date', COUNT(*) FROM dim_date
UNION ALL SELECT 'dim_drug', COUNT(*) FROM dim_drug
UNION ALL SELECT 'dim_reaction', COUNT(*) FROM dim_reaction
UNION ALL SELECT 'dim_patient', COUNT(*) FROM dim_patient
UNION ALL SELECT 'dim_reporter', COUNT(*) FROM dim_reporter
UNION ALL SELECT 'dim_seriousness', COUNT(*) FROM dim_seriousness;