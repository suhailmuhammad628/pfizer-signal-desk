# Purpose: Load Wes's gold marts and prioritized signals into MySQL.
# Input: gold Parquet on S3, MySQL ops_schema.sql and seed_products.sql.
# Output: 3 dashboard marts, operational signal rows, validation counts.
# Run: python -u load_marts.py (requires boto3, pyspark, mysql-connector-python,
#      Java 17, and MySQL Connector/J). Run on one EC2 or EMR node in local mode.
# AI assistance: ChatGPT helped draft the loader; owner must test and review it.

import os
import time
import tempfile
from getpass import getpass

import boto3
import mysql.connector
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.types import DoubleType, FloatType

bucket = os.getenv("GOLD_BUCKET", "isom671-faers-gold-wes")
host = os.getenv("MYSQL_HOST", "127.0.0.1")
port = int(os.getenv("MYSQL_PORT", "13306"))
user = os.getenv("MYSQL_USER", "pfizer_loader")
password = os.getenv("MYSQL_PASSWORD") or getpass("MySQL loader password: ")
database = "pfizer_safety"
jar = os.path.expanduser(os.getenv("MYSQL_JDBC_JAR", "~/jdbc/mysql-connector-j-8.4.0.jar"))
url = f"jdbc:mysql://{host}:{port}/{database}?rewriteBatchedStatements=true"
props = {"user": user, "password": password, "driver": "com.mysql.cj.jdbc.Driver"}

start = time.time()
s3 = boto3.client("s3")
spark = SparkSession.builder.appName("PfizerGoldToMySQL").master("local[2]") \
    .config("spark.jars", jar).config("spark.sql.shuffle.partitions", "8") \
    .config("spark.driver.memory", "1g").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Download only required Parquet files. Preserve Hive partition paths.
def download(prefix, root):
    count = 0
    for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".parquet"):
                path = os.path.join(root, key)
                os.makedirs(os.path.dirname(path), exist_ok=True)
                s3.download_file(bucket, key, path)
                count += 1
    if count == 0:
        raise ValueError(f"No Parquet files: {prefix}")
    print(f"[INFO] {prefix}: {count} files downloaded", flush=True)

# MySQL cannot store NaN or infinity in DOUBLE columns. Keep these as NULL.
def clean_numbers(df):
    for field in df.schema.fields:
        if isinstance(field.dataType, (DoubleType, FloatType)):
            c = F.col(field.name)
            df = df.withColumn(field.name, F.when(F.isnan(c) | (F.abs(c) == float("inf")),
                                                  F.lit(None).cast(field.dataType)).otherwise(c))
    return df

# Only replace derived tables, never the operational signal or review tables.
def write_table(df, table):
    n = df.count()
    if n == 0:
        raise ValueError(f"Refusing to load empty table: {table}")
    df.coalesce(2).write.mode("overwrite").jdbc(url, table, properties=props)
    actual = spark.read.jdbc(url, table, properties=props).count()
    print(f"[INFO] {table}: source={n}, MySQL={actual}", flush=True)
    if n != actual:
        raise ValueError(f"Row count mismatch: {table}")
    return n

try:
    with tempfile.TemporaryDirectory(prefix="pfizer_gold_") as root:
        marts = ["mart_competitor", "mart_current_signals", "mart_kpi_quarter"]
        for table in marts + ["top_signals"]:
            download(f"gold/{table}/", root)

        top = spark.read.parquet(os.path.join(root, "gold/top_signals"))
        keys = ["drug", "reaction", "year", "quarter"]
        top = top.select(*keys).distinct().cache()
        n_top = top.count()
        if not n_top:
            raise ValueError("No prioritized signals found")
        for row in top.select("year", "quarter").distinct().collect():
            if row.year is None or row.quarter not in ("Q1", "Q2", "Q3", "Q4"):
                raise ValueError(f"Unexpected partition: {row}")
            download(f"gold/signal_quarter/year={row.year}/quarter={row.quarter}/", root)

        # Recover year and quarter from the original directory structure.
        history = spark.read.parquet(os.path.join(root, "gold/signal_quarter"))
        selected = history.join(F.broadcast(top), keys, "inner").cache()
        n_selected = selected.count()
        if n_selected != n_top or selected.select(*keys).distinct().count() != n_top:
            raise ValueError(f"Quarterly signal join mismatch: top={n_top}, matched={n_selected}")

        products = spark.read.jdbc(url, "product", properties=props).select(
            "product_id", F.lower(F.trim("generic_name")).alias("generic_key"))
        selected = selected.withColumn("generic_key", F.lower(F.trim("drug")))
        # The shared scope calls Paxlovid nirmatrelvir/ritonavir; allow its single match term.
        selected = selected.withColumn("generic_key", F.when(F.col("generic_key") == "nirmatrelvir",
            F.lit("nirmatrelvir/ritonavir")).otherwise(F.col("generic_key")))
        missing = selected.join(products, "generic_key", "left_anti")
        if missing.count():
            missing.select("drug").distinct().show(truncate=False)
            raise ValueError("Unmapped drug names; check scope before loading")

        signals = selected.join(products, "generic_key").select(
            "product_id", F.col("reaction").alias("reaction_pt"), "year", "quarter",
            "a", "b", "c", "d", "prr", "ror",
            F.col("ror_lower").alias("ror_ci_lower"), F.col("ror_upper").alias("ror_ci_upper"),
            F.col("chi2").alias("chi_square"), F.col("is_signal").alias("signal_flag"))
        signals = clean_numbers(signals).cache()
        if signals.count() != n_top or signals.select("product_id", "reaction_pt", "year", "quarter").distinct().count() != n_top:
            raise ValueError("Product mapping produced duplicate or missing signal keys")
        if signals.filter(F.col("reaction_pt").isNull() | (F.length("reaction_pt") > 255)).count():
            raise ValueError("Invalid reaction term for MySQL schema")
        print(f"[INFO] Prioritized signal keys validated: {n_top}", flush=True)

        # Stage the three marts, keeping existing versions live until all counts match.
        for table in marts:
            df = clean_numbers(spark.read.parquet(os.path.join(root, "gold", table)))
            write_table(df, table + "_load_stage")
        write_table(signals, "signal_load_stage")

        conn = mysql.connector.connect(host=host, port=port, user=user, password=password, database=database)
        cursor = conn.cursor()
        try:
            # Keep signal_id, label status, citations and all review relationships on rerun.
            cursor.execute("""
                INSERT INTO `signal` (product_id, reaction_pt, `year`, `quarter`, a, b, c, d,
                    prr, ror, ror_ci_lower, ror_ci_upper, chi_square, signal_flag)
                SELECT product_id, reaction_pt, `year`, `quarter`, a, b, c, d, prr, ror,
                    ror_ci_lower, ror_ci_upper, chi_square, signal_flag
                FROM signal_load_stage
                ON DUPLICATE KEY UPDATE a=VALUES(a), b=VALUES(b), c=VALUES(c), d=VALUES(d),
                    prr=VALUES(prr), ror=VALUES(ror), ror_ci_lower=VALUES(ror_ci_lower),
                    ror_ci_upper=VALUES(ror_ci_upper), chi_square=VALUES(chi_square),
                    signal_flag=VALUES(signal_flag)
            """)
            cursor.execute("""
                SELECT COUNT(*) FROM signal_load_stage t JOIN `signal` s
                ON s.product_id=t.product_id AND s.reaction_pt=t.reaction_pt
                AND s.`year`=t.`year` AND s.`quarter`=t.`quarter`
            """)
            matched = cursor.fetchone()[0]
            if matched != n_top:
                raise ValueError(f"Operational signal mismatch: {matched} vs {n_top}")
            conn.commit()
            print(f"[INFO] Operational prioritized signals matched: {matched}", flush=True)

            # Swap all derived marts in a single RENAME statement.
            # These tables are disposable dashboard outputs, not review data.
            renames = []
            for table in marts:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}_load_old`")
                cursor.execute("SELECT COUNT(*) FROM information_schema.tables WHERE table_schema=%s AND table_name=%s", (database, table))
                if cursor.fetchone()[0]:
                    renames.append(f"`{table}` TO `{table}_load_old`")
                renames.append(f"`{table}_load_stage` TO `{table}`")
            cursor.execute("RENAME TABLE " + ", ".join(renames))
            for table in marts:
                cursor.execute(f"DROP TABLE IF EXISTS `{table}_load_old`")
                cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
                print(f"[INFO] {table}: {cursor.fetchone()[0]} rows live", flush=True)
            cursor.execute("DROP TABLE signal_load_stage")
            cursor.execute("SELECT COUNT(*) FROM `signal`")
            print(f"[INFO] Total operational signals: {cursor.fetchone()[0]}", flush=True)
            conn.commit()
        finally:
            cursor.close()
            conn.close()
        print(f"[INFO] Load completed in {time.time() - start:.2f} seconds", flush=True)
finally:
    spark.stop()
