# streaming_monitor.py
# Spark Structured Streaming demo: a live count of FAERS reports for the 15 study drugs.
# New openFDA files are dropped into a landing folder on S3 (drop_files.sh). Two queries run
# on the same stream:
#   1. live counts: reads one new file per micro-batch and updates, for each drug, the number
#      of reports where it is a suspect drug, how many were serious and how many involved a death
#   2. death alerts: every new report where a Pfizer study drug is a suspect and the patient
#      died is appended to a review queue on S3 (one row per report and drug)
# Run on the EMR primary node (and stop it with Ctrl+C when the last file is done):
#   spark-submit streaming_monitor.py 2> streaming_spark.log | tee streaming.log
# Input:  s3://BUCKET/streaming/landing/*.jsonl.gz  (copies of bronze files, one report per line)
#         s3://BUCKET/config/scope_drugs.csv
# Output: s3://BUCKET/logs/streaming_counts/        (latest running totals, one CSV)
#         s3://BUCKET/streaming/death_alerts/        (review queue, Parquet)
#         s3://BUCKET/streaming/checkpoint/, checkpoint_alerts/  (offsets and state, so a restart resumes)

import time
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"
LANDING = BASE + "/streaming/landing/"
CHECKPOINT = BASE + "/streaming/checkpoint/"
OUTPUT = BASE + "/logs/streaming_counts"
ALERTS = BASE + "/streaming/death_alerts/"
ALERTS_CHECKPOINT = BASE + "/streaming/checkpoint_alerts/"

spark = SparkSession.builder.appName("faers-streaming-monitor").getOrCreate()
spark.sparkContext.setLogLevel("WARN")
# the result has at most 15 rows, so a few shuffle partitions keep each batch fast
# (this cannot be changed later without deleting the checkpoint)
spark.conf.set("spark.sql.shuffle.partitions", 4)

# File streams need a schema. We only read the fields used below (same names as bronze).
SCHEMA = """
safetyreportid STRING, receivedate STRING, serious STRING, seriousnessdeath STRING,
patient STRUCT<
  reaction: ARRAY<STRUCT<reactionmeddrapt: STRING>>,
  drug: ARRAY<STRUCT<
    medicinalproduct: STRING, drugcharacterization: STRING,
    activesubstance: STRUCT<activesubstancename: STRING>,
    openfda: STRUCT<generic_name: ARRAY<STRING>>
  >>
>
"""

# 1. The study drugs (a small static table)
scope = spark.read.option("header", True).csv(BASE + "/config/scope_drugs.csv")
scope.createOrReplaceTempView("scope")
drugs = scope.collect()

# 2. The stream: one new file per micro-batch
new_reports = (spark.readStream
               .schema(SCHEMA)
               .option("maxFilesPerTrigger", 1)
               .json(LANDING))
new_reports.createOrReplaceTempView("new_reports")

# 3. Which study drugs are a suspect (drugcharacterization = 1) on each report.
#    One check per drug, so a report counts once per drug even if the drug is listed twice.
#    The name search is the same as in scope_extract.py (active substance, generic name, product name).
checks = []
for d in drugs:
    checks.append("""IF(exists(patient.drug, x -> x.drugcharacterization = '1' AND
        instr(upper(concat_ws(' ', x.activesubstance.activesubstancename,
                                   concat_ws(' ', x.openfda.generic_name), x.medicinalproduct)),
              '%s') > 0), '%s', NULL)""" % (d["match_term"], d["brand"]))

matched = spark.sql("""
    SELECT safetyreportid, receivedate, serious, seriousnessdeath,
           concat_ws(', ', transform(patient.reaction, r -> r.reactionmeddrapt)) AS reactions,
           input_file_name() AS source_file,
           explode(filter(array(%s), b -> b IS NOT NULL)) AS brand
    FROM new_reports
""" % ",\n".join(checks))
matched.createOrReplaceTempView("matched")

# 4. Running totals per drug (stream-static join with the drug list)
live_counts = spark.sql("""
    SELECT s.drug_class, m.brand, CAST(s.is_pfizer AS INT) AS is_pfizer,
           COUNT(*)                                AS suspect_reports,
           SUM(IF(m.serious = '1', 1, 0))          AS serious,
           SUM(IF(m.seriousnessdeath = '1', 1, 0)) AS deaths
    FROM matched m
    JOIN scope s ON m.brand = s.brand
    GROUP BY s.drug_class, m.brand, s.is_pfizer
""")

# 5. After every micro-batch: print the table and save it to S3
start = time.time()

def show_batch(batch_df, batch_id):
    batch_df = batch_df.orderBy("drug_class", "brand").persist()   # used twice below
    print("\n[INFO] batch %d done, %.0f s after start" % (batch_id, time.time() - start))
    batch_df.show(20, truncate=False)
    batch_df.coalesce(1).write.mode("overwrite").option("header", True).csv(OUTPUT)
    batch_df.unpersist()

query = (live_counts.writeStream
         .queryName("faers_live_counts")
         .outputMode("complete")                    # rewrite the full table each batch
         .trigger(processingTime="20 seconds")      # check for new files every 20 s
         .option("checkpointLocation", CHECKPOINT)  # offsets + state
         .foreachBatch(show_batch)
         .start())

# 6. Death alerts for the Pfizer drugs: no aggregation, so each new row is simply
#    appended (append mode). The file sink and its checkpoint write each report only once,
#    also after a restart.
alerts = spark.sql("""
    SELECT m.safetyreportid, to_date(m.receivedate, 'yyyyMMdd') AS receive_date,
           m.brand, s.ingredient, s.drug_class, m.reactions,
           regexp_extract(m.source_file, '[^/]+$', 0) AS source_file,
           current_timestamp() AS alert_time
    FROM matched m
    JOIN scope s ON m.brand = s.brand
    WHERE s.is_pfizer = '1' AND m.seriousnessdeath = '1'
""")

alert_query = (alerts.writeStream
               .queryName("faers_death_alerts")
               .format("parquet")
               .outputMode("append")                      # only new rows are written
               .trigger(processingTime="20 seconds")
               .option("checkpointLocation", ALERTS_CHECKPOINT)
               .start(ALERTS))

print("[INFO] Streaming started, watching", LANDING)
print("[INFO] Death alerts for Pfizer drugs go to", ALERTS)
spark.streams.awaitAnyTermination()
