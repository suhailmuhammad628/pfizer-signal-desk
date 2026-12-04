# test_signal_math.py
# Purpose: check signal_counts.sql and signal_metrics.sql against small
#          examples whose answers were calculated by hand
# Run:     python test_signal_math.py
# Output:  [PASS] or [FAIL] for each check, then "All tests passed"

import os
import sys
os.environ["PYSPARK_PYTHON"] = sys.executable   # Spark workers use the same Python as this script

from pyspark.sql import SparkSession
import pyspark.sql.functions as F

spark = SparkSession.builder.appName("test_signal_math").getOrCreate()
results = []

def check(name, actual, expected, tol=0.01):
    ok = actual is not None and abs(actual - expected) <= tol
    print("[PASS]" if ok else "[FAIL]", name, "actual:", actual, "expected:", expected)
    results.append(ok)

# ---------- Test 1: counting logic (9 counted reports) ----------
# Five traps on purpose:
#   1004 has an old version with a GI haemorrhage; it must be dropped by the latest-version filter
#   1007 lists apixaban as concomitant (drug_role = 2); it must not count for apixaban
#   1008 lists apixaban twice; it must count once
#   1009 has no generic name, only "ELIQUIS 2.5MG"; A's scope table maps it to apixaban,
#        so it must count as APIXABAN and not as a separate drug
#   1010 has apixaban but a blank reaction term; it forms no pair, so it must not change
#        any count (without the blank-reaction filter, b would be 2 and n would be 10)
drugs = spark.createDataFrame([
    ("1001", 1, 1, True,  1, "APIXABAN",     "ELIQUIS"),
    ("1001", 1, 2, True,  2, "ASPIRIN",      "ASPIRIN"),
    ("1002", 1, 1, True,  1, "APIXABAN",     "ELIQUIS"),
    ("1003", 1, 1, True,  1, "RIVAROXABAN",  "XARELTO"),
    ("1004", 1, 1, False, 1, "PALBOCICLIB",  "IBRANCE"),
    ("1004", 2, 1, True,  1, "PALBOCICLIB",  "IBRANCE"),
    ("1005", 1, 1, True,  1, "TOFACITINIB",  "XELJANZ"),
    ("1006", 1, 1, True,  1, "NIRMATRELVIR", "PAXLOVID"),
    ("1007", 1, 1, True,  1, "ASPIRIN",      "ASPIRIN"),
    ("1007", 1, 2, True,  2, "APIXABAN",     "ELIQUIS"),
    ("1008", 1, 1, True,  1, "APIXABAN",     "ELIQUIS"),
    ("1008", 1, 2, True,  1, "APIXABAN",     "ELIQUIS"),
    ("1009", 1, 1, True,  1, None,           "ELIQUIS 2.5MG"),
    ("1010", 1, 1, True,  1, "APIXABAN",     "ELIQUIS"),
], "safetyreportid string, safetyreportversion int, drug_seq int, is_latest_version boolean, "
   "drug_role int, generic_name string, product_name string")

# what A's report_drug_scope holds for these rows (in-scope drugs only, all drug roles)
scope = spark.createDataFrame([
    ("1001", 1, 1, "apixaban"),
    ("1002", 1, 1, "apixaban"),
    ("1003", 1, 1, "rivaroxaban"),
    ("1004", 1, 1, "palbociclib"),
    ("1004", 2, 1, "palbociclib"),
    ("1005", 1, 1, "tofacitinib"),
    ("1006", 1, 1, "nirmatrelvir/ritonavir"),
    ("1007", 1, 2, "apixaban"),
    ("1008", 1, 1, "apixaban"),
    ("1008", 1, 2, "apixaban"),
    ("1009", 1, 1, "apixaban"),
    ("1010", 1, 1, "apixaban"),
], "safetyreportid string, safetyreportversion int, drug_seq int, ingredient string")

reactions = spark.createDataFrame([
    ("1001", True,  "Gastrointestinal haemorrhage"),
    ("1001", True,  "Dizziness"),
    ("1002", True,  "Nausea"),
    ("1003", True,  "Gastrointestinal haemorrhage"),
    ("1004", False, "Gastrointestinal haemorrhage"),
    ("1004", True,  "Neutropenia"),
    ("1004", True,  "Fatigue"),
    ("1005", True,  "Herpes zoster"),
    ("1006", True,  "Dysgeusia"),
    ("1007", True,  "Gastrointestinal haemorrhage"),
    ("1008", True,  "Gastrointestinal haemorrhage"),
    ("1008", True,  "Anaemia"),
    ("1009", True,  "Gastrointestinal haemorrhage"),
    ("1010", True,  None),
], "safetyreportid string, is_latest_version boolean, reaction_pt string")

drugs.withColumn("year", F.lit(2024)).withColumn("quarter", F.lit("Q1")) \
    .createOrReplaceTempView("report_drug")
scope.createOrReplaceTempView("report_drug_scope")
reactions.withColumn("year", F.lit(2024)).withColumn("quarter", F.lit("Q1")) \
    .createOrReplaceTempView("report_reaction")

spark.sql(open("signal_counts.sql").read()).createOrReplaceTempView("counts")
metrics = spark.sql(open("signal_metrics.sql").read())
row = metrics.filter("drug = 'APIXABAN' AND reaction = 'Gastrointestinal haemorrhage'").first()

check("Test 1 a", row["a"], 3, 0)
check("Test 1 b", row["b"], 1, 0)
check("Test 1 c", row["c"], 2, 0)
check("Test 1 d", row["d"], 3, 0)
check("Test 1 N", row["n"], 9, 0)
check("Test 1 PRR", row["prr"], 1.875)
check("Test 1 ROR", row["ror"], 4.5)
check("Test 1 ROR lower", row["ror_lower"], 0.2513)
check("Test 1 ROR upper", row["ror_upper"], 80.57, 0.05)
check("Test 1 chi-square", row["chi2"], 0.1406)
check("Test 1 is_signal (0 = no)", int(row["is_signal"]), 0, 0)
check("Test 1 no drug named 'ELIQUIS 2.5MG' (rows)", metrics.filter("drug = 'ELIQUIS 2.5MG'").count(), 0, 0)

# ---------- Test 2: formulas on a large-sample example ----------
spark.createDataFrame(
    [(2024, "Q1", "DRUG_X", "REACTION_Y", 20, 980, 200, 98800, 100000)],
    "year int, quarter string, drug string, reaction string, a long, b long, c long, d long, n long"
).createOrReplaceTempView("counts")
row = spark.sql(open("signal_metrics.sql").read()).first()

check("Test 2 PRR", row["prr"], 9.9)
check("Test 2 ROR", row["ror"], 10.0816)
check("Test 2 ROR lower", row["ror_lower"], 6.339)
check("Test 2 ROR upper", row["ror_upper"], 16.033)
check("Test 2 chi-square", row["chi2"], 137.718, 0.05)
check("Test 2 is_signal (1 = yes)", int(row["is_signal"]), 1, 0)

if all(results):
    print("[INFO] All tests passed")
else:
    print("[ERROR] Some tests failed")
    sys.exit(1)