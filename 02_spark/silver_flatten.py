# silver_flatten.py
# This python file turns the bronze JSON (nested reports) into 3 flat parquet tables: report, report_drug, and report_reaction.
# It would also flag the latest version of each report (is_latest_version)
# It would run on EMR using this command: spark-submit silver_flatten.py

import time
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"
BRONZE = BASE + "/bronze/faers/"
SILVER = BASE + "/silver_full/"   # silver/ was the 2024-2025 run

spark = SparkSession.builder.appName("faers-silver-flatten").getOrCreate()
run_start = time.time()

# We will only have the fields we need (no schema inference, skips the big openfda lists)
SCHEMA = """
safetyreportid STRING, safetyreportversion STRING,
receivedate STRING, receiptdate STRING, reporttype STRING,
serious STRING, seriousnessdeath STRING, seriousnesslifethreatening STRING,
seriousnesshospitalization STRING, seriousnessdisabling STRING,
seriousnesscongenitalanomali STRING, seriousnessother STRING,
primarysourcecountry STRING, occurcountry STRING, companynumb STRING,
primarysource STRUCT<qualification: STRING, reportercountry: STRING>,
patient STRUCT<
  patientonsetage: STRING, patientonsetageunit: STRING,
  patientagegroup: STRING, patientsex: STRING, patientweight: STRING,
  reaction: ARRAY<STRUCT<reactionmeddrapt: STRING, reactionoutcome: STRING>>,
  drug: ARRAY<STRUCT<
    medicinalproduct: STRING, drugcharacterization: STRING,
    drugindication: STRING, drugadministrationroute: STRING, actiondrug: STRING,
    activesubstance: STRUCT<activesubstancename: STRING>,
    openfda: STRUCT<generic_name: ARRAY<STRING>, brand_name: ARRAY<STRING>,
                    manufacturer_name: ARRAY<STRING>, pharm_class_epc: ARRAY<STRING>>
  >>
>
"""

# Read bronze, year/quarter come from the folder names
bronze = spark.read.schema(SCHEMA).json(BRONZE)
bronze.createOrReplaceTempView("bronze")

# Rank versions of each report, 1 = latest
ranked = spark.sql("""
    SELECT *,
           row_number() OVER (PARTITION BY safetyreportid
                              ORDER BY CAST(safetyreportversion AS INT) DESC,
                                       receiptdate DESC, year DESC, quarter DESC) AS version_rank
    FROM bronze
    WHERE safetyreportid IS NOT NULL
""")
ranked.cache()
ranked.createOrReplaceTempView("ranked")

t = time.time()
bronze_rows = ranked.count()
read_secs = round(time.time() - t)
print("[INFO] Bronze reports read:", bronze_rows, "in", read_secs, "s")

# Report table
report = spark.sql("""
    SELECT safetyreportid,
           CAST(safetyreportversion AS INT)            AS safetyreportversion,
           version_rank = 1                            AS is_latest_version,
           to_date(receivedate, 'yyyyMMdd')            AS receive_date,
           to_date(receiptdate, 'yyyyMMdd')            AS receipt_date,
           CAST(reporttype AS INT)                     AS report_type,
           IF(serious = '1', 1, 0)                     AS serious,
           IF(seriousnessdeath = '1', 1, 0)            AS seriousness_death,
           IF(seriousnesslifethreatening = '1', 1, 0)  AS seriousness_lifethreatening,
           IF(seriousnesshospitalization = '1', 1, 0)  AS seriousness_hospitalization,
           IF(seriousnessdisabling = '1', 1, 0)        AS seriousness_disabling,
           IF(seriousnesscongenitalanomali = '1', 1, 0) AS seriousness_congenital,
           IF(seriousnessother = '1', 1, 0)            AS seriousness_other,
           primarysourcecountry                        AS source_country,
           occurcountry                                AS occur_country,
           companynumb                                 AS company_number,
           CASE primarysource.qualification
                WHEN '1' THEN 'Physician'
                WHEN '2' THEN 'Pharmacist'
                WHEN '3' THEN 'Other health professional'
                WHEN '4' THEN 'Lawyer'
                WHEN '5' THEN 'Consumer'
                ELSE 'Unknown' END                     AS reporter_type,
           ROUND(CAST(patient.patientonsetage AS DOUBLE) *
                CASE patient.patientonsetageunit
                     WHEN '800' THEN 10            -- decades
                     WHEN '801' THEN 1             -- years
                     WHEN '802' THEN 1 / 12        -- months
                     WHEN '803' THEN 1 / 52.18     -- weeks
                     WHEN '804' THEN 1 / 365.25    -- days
                     WHEN '805' THEN 1 / 8766      -- hours
                END, 1)                                AS age_years,
           CASE patient.patientsex
                WHEN '1' THEN 'M' WHEN '2' THEN 'F' ELSE 'U' END AS sex,
           CAST(patient.patientweight AS DOUBLE)       AS weight_kg,
           size(patient.drug)                          AS n_drugs,
           size(patient.reaction)                      AS n_reactions,
           year, quarter
    FROM ranked
""")

# Drug table (posexplode keeps the drug position as drug_seq)
report_drug = spark.sql("""
    SELECT safetyreportid,
           CAST(safetyreportversion AS INT)            AS safetyreportversion,
           version_rank = 1                            AS is_latest_version,
           drug_pos + 1                                AS drug_seq,
           CAST(d.drugcharacterization AS INT)         AS drug_role,
           upper(trim(d.medicinalproduct))             AS product_name,
           upper(trim(d.activesubstance.activesubstancename)) AS active_substance,
           upper(concat_ws('|', d.openfda.generic_name))      AS generic_name,
           upper(concat_ws('|', d.openfda.brand_name))        AS brand_name,
           upper(concat_ws('|', d.openfda.manufacturer_name)) AS manufacturer_name,
           concat_ws('|', d.openfda.pharm_class_epc)          AS pharm_class_epc,
           d.drugindication                            AS indication,
           d.drugadministrationroute                   AS route_code,
           CAST(d.actiondrug AS INT)                   AS action_drug,
           year, quarter
    FROM ranked
    LATERAL VIEW posexplode(patient.drug) dv AS drug_pos, d
""")

# Reaction table
report_reaction = spark.sql("""
    SELECT safetyreportid,
           CAST(safetyreportversion AS INT)            AS safetyreportversion,
           version_rank = 1                            AS is_latest_version,
           rx.reactionmeddrapt                         AS reaction_pt,
           CAST(rx.reactionoutcome AS INT)             AS reaction_outcome,
           year, quarter
    FROM ranked
    LATERAL VIEW explode(patient.reaction) rv AS rx
""")

# We will write parquet partitioned by year/quarter (repartition = one file per quarter)
results = [("bronze_reports_read", bronze_rows, read_secs)]
for name, df in [("report", report), ("report_drug", report_drug), ("report_reaction", report_reaction)]:
    t = time.time()
    (df.repartition("year", "quarter")
       .write.mode("overwrite")
       .partitionBy("year", "quarter")
       .parquet(SILVER + name))
    secs = round(time.time() - t)
    rows = spark.read.parquet(SILVER + name).count()
    print("[INFO] %s: %d rows written in %d s" % (SILVER + name, rows, secs))
    results.append((name, rows, secs))

# Checks
report_pq = spark.read.parquet(SILVER + "report")
report_pq.createOrReplaceTempView("report_pq")
checks = spark.sql("""
    SELECT COUNT(*)                                  AS report_versions,
           COUNT(DISTINCT safetyreportid)            AS distinct_reports,
           SUM(IF(is_latest_version, 1, 0))          AS latest_versions,
           SUM(IF(receive_date IS NULL, 1, 0))       AS missing_receive_date,
           SUM(IF(age_years IS NULL, 1, 0))          AS missing_age,
           SUM(IF(n_drugs = 0, 1, 0))                AS reports_without_drugs
    FROM report_pq
""").collect()[0]
for key, value in checks.asDict().items():
    print("[INFO]", key, "=", value)
    results.append((key, value, 0))

results.append(("total_run_seconds", 0, round(time.time() - run_start)))
(spark.createDataFrame(results, ["metric", "value", "seconds"])
      .coalesce(1).write.mode("overwrite").option("header", True)
      .csv(BASE + "/logs/silver_full_counts"))

print("[INFO] Silver layer finished in %.1f minutes" % ((time.time() - run_start) / 60))
spark.stop()
