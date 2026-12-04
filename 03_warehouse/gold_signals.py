# gold_signals.py
# Purpose: compute signal metrics for every drug x reaction x quarter and write
#          the gold quarterly signal table
# Input:   SILVER/report_drug, SILVER/report_drug_scope (A's matching of the 15 in-scope drugs),
#          SILVER/report_reaction
# Output:  GOLD/signal_quarter (Parquet, partitioned by year and quarter)
# Needs:   signal_counts.sql and signal_metrics.sql in the same folder
# Run:     spark-submit gold_signals.py    (EMR, after changing SILVER and GOLD with sed)
#          The local sample has no report_drug_scope, so the logic is checked with
#          test_signal_math.py instead of a local run

from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("gold_signals").getOrCreate()

SILVER = "data/silver_local"
GOLD = "data/gold_local"

spark.read.parquet(SILVER + "/report_drug").createOrReplaceTempView("report_drug")
spark.read.parquet(SILVER + "/report_drug_scope").createOrReplaceTempView("report_drug_scope")
spark.read.parquet(SILVER + "/report_reaction").createOrReplaceTempView("report_reaction")

# 1. 2x2 counts
counts = spark.sql(open("signal_counts.sql").read())
counts.cache()   # used several times below, so keep it in memory instead of recomputing

print("[INFO] drug-reaction pairs:", counts.count())
print("[INFO] rows where a+b+c+d != n (should be 0):", counts.filter("a + b + c + d != n").count())
print("[INFO] rows with a negative cell (should be 0):", counts.filter("a < 0 OR b < 0 OR c < 0 OR d < 0").count())

# every in-scope drug should appear under its standard name
scope_names = spark.sql("SELECT DISTINCT UPPER(ingredient) AS drug FROM report_drug_scope")
print("[INFO] in-scope drugs found in the output (should be 15):",
      counts.select("drug").distinct().join(scope_names, "drug").count())

# 2. signal metrics
counts.createOrReplaceTempView("counts")
signals = spark.sql(open("signal_metrics.sql").read())
print("[INFO] pairs flagged as signals:", signals.filter("is_signal").count())

# 3. write out; dynamic mode replaces only the quarters written in this run
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")
signals.write.mode("overwrite").partitionBy("year", "quarter").parquet(GOLD + "/signal_quarter")

check = spark.read.parquet(GOLD + "/signal_quarter")
print("[INFO] rows written:", check.count())