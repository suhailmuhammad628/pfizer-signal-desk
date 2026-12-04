# export_explorer_csv.py
# Purpose: convert the gold mart_current_signals table (Parquet) into one CSV
#          for the Signal Explorer page
# Input:   data/mart_current_signals/ (Parquet files downloaded from
#          s3://isom671-faers-gold-wes/gold/mart_current_signals/)
# Output:  data/explorer/current_signals.csv
# Run:     python export_explorer_csv.py

import os
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("export_explorer_csv").getOrCreate()

df = spark.read.parquet("data/mart_current_signals")
df.printSchema()
print("[INFO] rows:", df.count())

os.makedirs("data/explorer", exist_ok=True)
# the table is small, so pandas can write it as one CSV file with a header
df.toPandas().to_csv("data/explorer/current_signals.csv", index=False)
print("[INFO] wrote data/explorer/current_signals.csv")
