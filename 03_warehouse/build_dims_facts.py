# build_dims_facts.py
# Purpose: build the star schema around the gold signal table: six dimensions and the
#          report-reaction fact (grain: one report x one suspect drug x one reaction)
# Input:   SILVER/report, SILVER/report_drug, SILVER/report_drug_scope, SILVER/report_reaction,
#          GOLD/signal_quarter (for the consistency check)
# Output:  GOLD/dim_date, GOLD/dim_drug, GOLD/dim_reaction, GOLD/dim_patient,
#          GOLD/dim_reporter, GOLD/dim_seriousness (Parquet)
#          GOLD/fact_report_reaction (Parquet, partitioned by year and quarter)
# Run:     spark-submit build_dims_facts.py    (EMR, after changing SILVER and GOLD with sed)

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("build_dims_facts").getOrCreate()

SILVER = "data/silver_local"
GOLD = "data/gold_local"

for name in ["report", "report_drug", "report_drug_scope", "report_reaction"]:
    spark.read.parquet(SILVER + "/" + name).createOrReplaceTempView(name)
spark.read.parquet(GOLD + "/signal_quarter").createOrReplaceTempView("signal_quarter")

# 1. one row per report (latest version) with the attributes the dimensions describe
spark.sql("""
    SELECT safetyreportid,
           receipt_date AS date_key,
           CASE WHEN age_years IS NULL OR age_years > 120 THEN 'Unknown'   -- ages above 120 are entry errors
                WHEN age_years < 18 THEN '0-17'
                WHEN age_years < 45 THEN '18-44'
                WHEN age_years < 65 THEN '45-64'
                WHEN age_years < 75 THEN '65-74'
                ELSE '75+' END AS age_group,
           COALESCE(sex, 'U') AS sex,
           COALESCE(reporter_type, 'Unknown') AS reporter_key,
           CASE WHEN serious = 1 THEN 1 ELSE 0 END AS serious,
           CASE WHEN seriousness_death = 1 THEN 1 ELSE 0 END AS death,
           CASE WHEN seriousness_lifethreatening = 1 THEN 1 ELSE 0 END AS lifethreatening,
           CASE WHEN seriousness_hospitalization = 1 THEN 1 ELSE 0 END AS hospitalization,
           CASE WHEN seriousness_disabling = 1 THEN 1 ELSE 0 END AS disabling,
           CASE WHEN seriousness_congenital = 1 THEN 1 ELSE 0 END AS congenital,
           CASE WHEN seriousness_other = 1 THEN 1 ELSE 0 END AS other
    FROM report
    WHERE is_latest_version
""").createOrReplaceTempView("report_attrs_raw")

report_attrs = spark.sql("""
    SELECT *,
           CONCAT(age_group, '|', sex) AS patient_key,
           CONCAT(serious, death, lifethreatening, hospitalization, disabling, congenital, other)
               AS seriousness_key
    FROM report_attrs_raw
""")
report_attrs.cache()   # used by the fact and by four dimensions
report_attrs.createOrReplaceTempView("report_attrs")

# 2. fact: one row per report x suspect drug x reaction; same drug rules as signal_counts.sql
fact = spark.sql("""
    WITH suspect AS (
        SELECT DISTINCT d.safetyreportid, d.year, d.quarter,
               COALESCE(UPPER(s.ingredient), UPPER(d.generic_name), UPPER(d.product_name)) AS drug
        FROM report_drug d
        LEFT JOIN report_drug_scope s
          ON  d.safetyreportid      = s.safetyreportid
          AND d.safetyreportversion = s.safetyreportversion
          AND d.drug_seq            = s.drug_seq
        WHERE d.is_latest_version
          AND d.drug_role = 1
          AND COALESCE(s.ingredient, d.generic_name, d.product_name) IS NOT NULL
    ),
    reactions AS (
        SELECT DISTINCT safetyreportid, reaction_pt AS reaction
        FROM report_reaction
        WHERE is_latest_version
          AND reaction_pt IS NOT NULL   -- same rule as signal_counts.sql
    )
    SELECT s.safetyreportid, r.date_key, s.drug, x.reaction,
           r.patient_key, r.reporter_key, r.seriousness_key,
           s.year, s.quarter
    FROM suspect s
    JOIN reactions x ON s.safetyreportid = x.safetyreportid
    LEFT JOIN report_attrs r ON s.safetyreportid = r.safetyreportid
""")

spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
fact.write.mode("overwrite").partitionBy("year", "quarter").parquet(GOLD + "/fact_report_reaction")
spark.read.parquet(GOLD + "/fact_report_reaction").createOrReplaceTempView("fact_report_reaction")

# 3. dimensions
dims = {
    "dim_date": """
        SELECT DISTINCT date_key, YEAR(date_key) AS year,
               CONCAT('Q', QUARTER(date_key)) AS quarter, MONTH(date_key) AS month
        FROM report_attrs WHERE date_key IS NOT NULL""",
    "dim_patient": """
        SELECT DISTINCT patient_key, age_group, sex FROM report_attrs""",
    "dim_reporter": """
        SELECT DISTINCT reporter_key, reporter_key AS reporter_type,
               CASE WHEN reporter_key IN ('Physician', 'Pharmacist', 'Other health professional') THEN 1
                    WHEN reporter_key IN ('Consumer', 'Lawyer') THEN 0 END AS is_health_professional
        FROM report_attrs""",
    "dim_seriousness": """
        SELECT DISTINCT seriousness_key, serious, death, lifethreatening, hospitalization,
               disabling, congenital, other,
               CASE WHEN death = 1 THEN 'Death'
                    WHEN lifethreatening = 1 THEN 'Life-threatening'
                    WHEN hospitalization = 1 THEN 'Hospitalization'
                    WHEN disabling = 1 THEN 'Disability'
                    WHEN congenital = 1 THEN 'Congenital anomaly'
                    WHEN serious = 1 OR other = 1 THEN 'Other serious'
                    ELSE 'Not serious' END AS most_severe
        FROM report_attrs""",
    "dim_reaction": """
        SELECT DISTINCT reaction FROM fact_report_reaction""",
    "dim_drug": """
        SELECT f.drug, i.brand, i.drug_class,
               COALESCE(i.is_pfizer, 0) AS is_pfizer,
               CASE WHEN i.drug IS NULL THEN 0 ELSE 1 END AS in_scope
        FROM (SELECT DISTINCT drug FROM fact_report_reaction) f
        LEFT JOIN (SELECT DISTINCT UPPER(ingredient) AS drug, brand, drug_class, is_pfizer
                   FROM report_drug_scope) i
          ON f.drug = i.drug""",
}

for name in dims:
    spark.sql(dims[name]).write.mode("overwrite").parquet(GOLD + "/" + name)
    print("[INFO]", name, "rows:", spark.read.parquet(GOLD + "/" + name).count())

# 4. checks
print("[INFO] fact_report_reaction rows:", spark.sql("SELECT COUNT(*) AS n FROM fact_report_reaction").first()["n"])
print("[INFO] fact rows with no matching report (should be 0):",
      spark.sql("SELECT COUNT(*) AS n FROM fact_report_reaction WHERE patient_key IS NULL").first()["n"])

# counting fact rows per drug x reaction x quarter must give the same a as signal_quarter
mismatch = spark.sql("""
    SELECT COUNT(*) AS n
    FROM (SELECT year, quarter, drug, reaction, COUNT(*) AS a
          FROM fact_report_reaction GROUP BY year, quarter, drug, reaction) f
    FULL OUTER JOIN signal_quarter s
      ON f.year = s.year AND f.quarter = s.quarter AND f.drug = s.drug AND f.reaction = s.reaction
    WHERE f.a IS NULL OR s.a IS NULL OR f.a != s.a
""").first()["n"]
print("[INFO] counts that differ from signal_quarter (should be 0):", mismatch)