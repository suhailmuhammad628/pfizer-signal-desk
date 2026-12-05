# streaming_check.py
# Checks the streaming results: counts the same files in the landing folder again with a
# normal batch job and compares them with (1) the last table saved by the stream and
# (2) the death alerts the stream wrote, including a check for duplicate alerts.
# Run on the EMR primary node after stopping streaming_monitor.py:
#   spark-submit streaming_check.py 2> /dev/null | tee streaming_check.log

from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"
LANDING = BASE + "/streaming/landing/"
OUTPUT = BASE + "/logs/streaming_counts"
ALERTS = BASE + "/streaming/death_alerts/"

spark = SparkSession.builder.appName("faers-streaming-check").getOrCreate()
spark.sparkContext.setLogLevel("WARN")

SCHEMA = """
safetyreportid STRING, receivedate STRING, serious STRING, seriousnessdeath STRING,
patient STRUCT<
  drug: ARRAY<STRUCT<
    medicinalproduct: STRING, drugcharacterization: STRING,
    activesubstance: STRUCT<activesubstancename: STRING>,
    openfda: STRUCT<generic_name: ARRAY<STRING>>
  >>
>
"""

scope = spark.read.option("header", True).csv(BASE + "/config/scope_drugs.csv")
scope.createOrReplaceTempView("scope")

# same files, read as a normal (batch) DataFrame
reports = spark.read.schema(SCHEMA).json(LANDING)
reports.createOrReplaceTempView("reports")
files = reports.selectExpr("input_file_name() AS f").distinct().count()
print("[INFO] Files in the landing folder: %d | reports in them: %d" % (files, reports.count()))

checks = []
for d in scope.collect():
    checks.append("""IF(exists(patient.drug, x -> x.drugcharacterization = '1' AND
        instr(upper(concat_ws(' ', x.activesubstance.activesubstancename,
                                   concat_ws(' ', x.openfda.generic_name), x.medicinalproduct)),
              '%s') > 0), '%s', NULL)""" % (d["match_term"], d["brand"]))

spark.sql("""
    SELECT safetyreportid, serious, seriousnessdeath,
           explode(filter(array(%s), b -> b IS NOT NULL)) AS brand
    FROM reports
""" % ",\n".join(checks)).createOrReplaceTempView("matched")

spark.sql("""
    SELECT m.brand,
           COUNT(*)                                AS suspect_reports,
           SUM(IF(m.serious = '1', 1, 0))          AS serious,
           SUM(IF(m.seriousnessdeath = '1', 1, 0)) AS deaths
    FROM matched m
    GROUP BY m.brand
""").createOrReplaceTempView("batch_counts")

spark.read.option("header", True).option("inferSchema", True).csv(OUTPUT) \
     .createOrReplaceTempView("stream_counts")

compare = spark.sql("""
    SELECT COALESCE(b.brand, s.brand) AS brand,
           s.suspect_reports AS stream_reports, b.suspect_reports AS batch_reports,
           s.serious AS stream_serious, b.serious AS batch_serious,
           s.deaths AS stream_deaths, b.deaths AS batch_deaths
    FROM batch_counts b
    FULL OUTER JOIN stream_counts s ON b.brand = s.brand
    ORDER BY batch_reports DESC
""")
compare.show(20, truncate=False)

diff = compare.filter("""stream_reports IS NULL OR batch_reports IS NULL
                         OR stream_reports <> batch_reports OR stream_serious <> batch_serious
                         OR stream_deaths <> batch_deaths""").count()
print("[INFO] Drugs where stream and batch differ: %d" % diff)

# Death alerts: the same rule as the stream (Pfizer drug as suspect, patient died)
spark.sql("""
    SELECT m.safetyreportid, m.brand
    FROM matched m JOIN scope s ON m.brand = s.brand
    WHERE s.is_pfizer = '1' AND m.seriousnessdeath = '1'
""").createOrReplaceTempView("batch_alerts")
spark.read.parquet(ALERTS).createOrReplaceTempView("stream_alerts")

spark.sql("""
    SELECT brand, COUNT(*) AS alerts FROM stream_alerts GROUP BY brand ORDER BY alerts DESC
""").show(truncate=False)
spark.sql("""
    SELECT safetyreportid, receive_date, brand, source_file, substr(reactions, 1, 60) AS reactions
    FROM stream_alerts ORDER BY receive_date DESC, safetyreportid
""").show(5, truncate=False)

a = spark.sql("""
    SELECT (SELECT COUNT(*) FROM stream_alerts)                                          AS stream_alerts,
           (SELECT COUNT(*) FROM batch_alerts)                                           AS batch_alerts,
           (SELECT COUNT(*) FROM stream_alerts) -
           (SELECT COUNT(*) FROM (SELECT DISTINCT safetyreportid, brand FROM stream_alerts)) AS duplicates,
           (SELECT COUNT(*) FROM batch_alerts b LEFT ANTI JOIN stream_alerts s
               ON b.safetyreportid = s.safetyreportid AND b.brand = s.brand)              AS missing_in_stream
""").collect()[0]
print("[INFO] Death alerts: stream %d | batch %d | duplicates %d | missing in stream %d"
      % (a["stream_alerts"], a["batch_alerts"], a["duplicates"], a["missing_in_stream"]))
spark.stop()
