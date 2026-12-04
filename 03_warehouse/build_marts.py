# build_marts.py
# Purpose: build the small summary tables (marts) for the app and the top-signal
#          list for the label checker, from the gold signal table
# Input:   GOLD/signal_quarter, SILVER/report_drug, SILVER/report_drug_scope, SILVER/report
# Output:  GOLD/mart_current_signals  15 drugs x reactions, latest quarter (for B -> MySQL)
#          GOLD/mart_kpi_quarter      15 drugs x quarters: reports, serious share, signals (for B)
#          GOLD/mart_competitor       same class, reaction and quarter: ROR side by side (for B)
#          GOLD/top_signals           up to 10 signals per drug, latest quarter (for D)
#          GOLD/top_signals_csv       the same list as one CSV file (for D)
# Run:     spark-submit build_marts.py    (EMR, after changing SILVER and GOLD with sed)

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("build_marts").getOrCreate()

SILVER = "data/silver_local"
GOLD = "data/gold_local"
LATEST_YEAR = 2025
LATEST_QUARTER = "Q4"

# reaction terms about how a drug was used, not about the body; dropped from the top list
NON_MEDICAL = ["%product%", "off label use", "hospitalisation", "drug ineffective", "%therapy%",
               "immunisation", "death", "%progression%", "%noncompliance%",
               "%error%", "%wrong%", "%incorrect%", "%omission%", "%misuse%",
               "%exposure%", "%inappropriate%", "%underdose%", "%overdose%",
               "no adverse event", "surgery", "%arthroplasty%", "condition aggravated",
               "illness", "treatment failure"]

# the disease the drug is given for (confounding by indication); events the drug is meant
# to prevent, such as pulmonary embolism for anticoagulants, are kept for reviewers
INDICATION_TERMS = ["covid-19", "disease recurrence", "rheumatoid arthritis", "crohn%",
                    "prostate cancer", "prostatic specific antigen increased", "%metasta%",
                    "atrial fibrillation"]

spark.read.parquet(GOLD + "/signal_quarter").createOrReplaceTempView("signal_quarter")
spark.read.parquet(SILVER + "/report_drug").createOrReplaceTempView("report_drug")
spark.read.parquet(SILVER + "/report_drug_scope").createOrReplaceTempView("report_drug_scope")
spark.read.parquet(SILVER + "/report").createOrReplaceTempView("report")

# drug attributes, one row per in-scope drug (from A's scope table)
drug_info = spark.sql("""
    SELECT DISTINCT UPPER(ingredient) AS drug, brand, drug_class, is_pfizer
    FROM report_drug_scope
""")
drug_info.createOrReplaceTempView("drug_info")
print("[INFO] in-scope drugs (should be 15):", drug_info.count())

# check how seriousness is coded before using it (silver codes 1 = serious, 0 = not serious)
print("[INFO] values of serious in the report table:")
spark.sql("SELECT serious, COUNT(*) AS n FROM report WHERE is_latest_version GROUP BY serious").show()

# 1. current signals: every reaction of the 15 drugs in the latest quarter
current = spark.sql(f"""
    SELECT s.drug, i.brand, i.drug_class, i.is_pfizer, s.reaction,
           s.a, s.prr, s.ror, s.ror_lower, s.ror_upper, s.chi2, s.is_signal
    FROM signal_quarter s
    JOIN drug_info i ON s.drug = i.drug
    WHERE s.year = {LATEST_YEAR} AND s.quarter = '{LATEST_QUARTER}'
""")

# 2. KPIs per drug and quarter
kpi = spark.sql("""
    WITH drug_reports AS (      -- one row per report x in-scope suspect drug, latest version
        SELECT DISTINCT d.safetyreportid, d.year, d.quarter, UPPER(s.ingredient) AS drug
        FROM report_drug d
        JOIN report_drug_scope s
          ON  d.safetyreportid      = s.safetyreportid
          AND d.safetyreportversion = s.safetyreportversion
          AND d.drug_seq            = s.drug_seq
        WHERE d.is_latest_version AND d.drug_role = 1
    ),
    report_stats AS (           -- reports and share of serious reports
        SELECT dr.drug, dr.year, dr.quarter,
               COUNT(*) AS n_reports,
               AVG(CASE WHEN r.serious = 1 THEN 1.0 ELSE 0.0 END) AS serious_share
        FROM drug_reports dr
        JOIN report r ON dr.safetyreportid = r.safetyreportid AND r.is_latest_version
        GROUP BY dr.drug, dr.year, dr.quarter
    ),
    signal_stats AS (           -- pairs meeting the Evans criteria
        SELECT drug, year, quarter, SUM(CASE WHEN is_signal THEN 1 ELSE 0 END) AS n_signals
        FROM signal_quarter
        WHERE drug IN (SELECT drug FROM drug_info)
        GROUP BY drug, year, quarter
    )
    SELECT r.drug, r.year, r.quarter, r.n_reports, r.serious_share,
           COALESCE(g.n_signals, 0) AS n_signals
    FROM report_stats r
    LEFT JOIN signal_stats g ON r.drug = g.drug AND r.year = g.year AND r.quarter = g.quarter
""")

# 3. competitor comparison: keep a reaction only if at least two drugs of the class report it
competitor = spark.sql("""
    WITH in_scope AS (
        SELECT i.drug_class, s.reaction, s.drug, s.year, s.quarter,
               s.ror, s.ror_lower, s.ror_upper,
               COUNT(*) OVER (PARTITION BY i.drug_class, s.reaction, s.year, s.quarter) AS n_drugs
        FROM signal_quarter s
        JOIN drug_info i ON s.drug = i.drug
    )
    SELECT drug_class, reaction, drug, year, quarter, ror, ror_lower, ror_upper
    FROM in_scope
    WHERE n_drugs >= 2
""")

# 4. top signals for the label checker: rank within each drug by the number of reports (a);
#    ranking by the ROR lower bound put rare terms from a few multi-reaction reports first
exclude = ""
for term in NON_MEDICAL + INDICATION_TERMS:
    exclude += " AND LOWER(s.reaction) NOT LIKE '" + term + "'"

top = spark.sql(f"""
    WITH ranked AS (
        SELECT s.drug, s.reaction, s.year, s.quarter, s.a, s.prr, s.ror, s.ror_lower,
               ROW_NUMBER() OVER (PARTITION BY s.drug ORDER BY s.a DESC, s.ror_lower DESC) AS `rank`
        FROM signal_quarter s
        JOIN drug_info i ON s.drug = i.drug
        WHERE s.year = {LATEST_YEAR} AND s.quarter = '{LATEST_QUARTER}'
          AND s.is_signal AND s.a >= 5 {exclude}
    )
    SELECT * FROM ranked WHERE `rank` <= 10
""")

# write out; each run replaces the previous version of every table
current.write.mode("overwrite").parquet(GOLD + "/mart_current_signals")
kpi.write.mode("overwrite").parquet(GOLD + "/mart_kpi_quarter")
competitor.write.mode("overwrite").parquet(GOLD + "/mart_competitor")
top.write.mode("overwrite").parquet(GOLD + "/top_signals")
top.coalesce(1).write.mode("overwrite").option("header", True).csv(GOLD + "/top_signals_csv")

# read back and report
for name in ["mart_current_signals", "mart_kpi_quarter", "mart_competitor", "top_signals"]:
    print("[INFO]", name, "rows:", spark.read.parquet(GOLD + "/" + name).count())

print("[INFO] top signals per drug (10 = full):")
spark.read.parquet(GOLD + "/top_signals").groupBy("drug").count().orderBy("drug").show(15)

print("[INFO] example: top signals for APIXABAN")
spark.read.parquet(GOLD + "/top_signals").filter("drug = 'APIXABAN'") \
    .orderBy("rank").show(10, truncate=False)