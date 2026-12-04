# spark_reaction_count.py
# This Python file does the same count as mr_reaction_count.py (reports per reaction term in 2025)
# with Spark SQL, then compares the two results term by term and prints both run times.
# Run it after the MapReduce job, in the same folder:
#   spark-submit spark_reaction_count.py
# The MapReduce time is read from mr_seconds.txt (written by the run command in the README).

import os
import json
import time
from pyspark.sql import SparkSession

BASE = "s3://isom671-faers-suhail"
INPUT = BASE + "/bronze/faers/year=2025/"
MR_OUTPUT = "hdfs:///user/hadoop/mr_reactions"

spark = SparkSession.builder.appName("faers-spark-reaction-count").getOrCreate()

# Spark version: only the reaction terms are read from the JSON
start = time.time()
spark.read.schema("patient STRUCT<reaction: ARRAY<STRUCT<reactionmeddrapt: STRING>>>") \
     .json(INPUT).createOrReplaceTempView("bronze_2025")
spark_counts = spark.sql("""
    SELECT term, COUNT(*) AS reports
    FROM bronze_2025
    LATERAL VIEW explode(array_distinct(filter(transform(patient.reaction, r -> r.reactionmeddrapt),
                                               t -> t IS NOT NULL))) tv AS term
    GROUP BY term
""").collect()
spark_secs = time.time() - start
spark_dict = {r["term"]: r["reports"] for r in spark_counts}

# MapReduce output: one line per term, "term"<tab>count (mrjob writes both as JSON)
mr_dict = {}
for row in spark.read.text(MR_OUTPUT).collect():
    key, value = row["value"].split("\t")
    mr_dict[json.loads(key)] = json.loads(value)

mr_secs = 0.0
if os.path.exists("mr_seconds.txt"):
    mr_secs = float(open("mr_seconds.txt").read().strip())

different = [t for t in set(spark_dict) | set(mr_dict) if spark_dict.get(t) != mr_dict.get(t)]
print("[INFO] reaction terms: MapReduce %d | Spark %d | terms that differ: %d"
      % (len(mr_dict), len(spark_dict), len(different)))
print("[INFO] report-term pairs counted: MapReduce %d | Spark %d"
      % (sum(mr_dict.values()), sum(spark_dict.values())))
if mr_secs:
    print("[INFO] run time: MapReduce %.0f s | Spark %.0f s | Spark %.1fx faster" % (mr_secs, spark_secs, mr_secs / spark_secs))
else:
    print("[INFO] run time: Spark %.0f s (mr_seconds.txt not found)" % spark_secs)
for term, n in sorted(spark_dict.items(), key=lambda x: -x[1])[:10]:
    print("[INFO]    %-40s %d reports" % (term, n))

results = [("mapreduce_seconds", round(mr_secs, 1)), ("spark_seconds", round(spark_secs, 1)),
           ("terms_mapreduce", float(len(mr_dict))), ("terms_spark", float(len(spark_dict))),
           ("terms_that_differ", float(len(different)))]
(spark.createDataFrame(results, ["metric", "value"]).coalesce(1)
      .write.mode("overwrite").option("header", True).csv(BASE + "/logs/mr_vs_spark"))
spark.stop()
