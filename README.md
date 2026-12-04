# Pfizer Signal Desk: Label-Aware Drug Safety Surveillance on FAERS

ISOM 671 Managing Big Data, Group Project

Team: Yuan Chen, Yuewen Wei, Zhu Zijing, Muhammad Suhail

An enterprise data platform for a drug-safety team. It loads ten years of FDA
adverse event reports (FAERS), builds a star-schema warehouse to find
disproportionate drug-event pairs (PRR / ROR), checks each signal against the
drug label with a RAG assistant, and lets reviewers record decisions in a
Streamlit app.

Study scope: 15 drugs in 5 classes, five Pfizer products and their main competitors.

| Class | Pfizer drug | Comparators |
|---|---|---|
| Anticoagulants (DOAC) | Eliquis (apixaban) | Xarelto, Pradaxa, Savaysa |
| CDK4/6 inhibitors | Ibrance (palbociclib) | Kisqali, Verzenio |
| JAK inhibitors | Xeljanz (tofacitinib) | Rinvoq, Olumiant |
| Androgen receptor inhibitors | Xtandi (enzalutamide) | Erleada, Nubeqa |
| COVID-19 oral antivirals | Paxlovid (nirmatrelvir/ritonavir) | Lagevrio |

The list lives in `config/scope_drugs.csv` and every part of the project uses it.

---

## Architecture

```
openFDA bulk files (1,173 zips, ~80 GB)
        |
        v   01_ingest/download_faers.py  (Python on the EMR primary node)
S3 bronze: gzip JSON Lines, year=/quarter=        67.4 GiB, 13,836,635 reports
        |
        v   02_spark/silver_flatten.py   (Spark SQL on EMR)
S3 silver_full: Parquet report / report_drug / report_reaction   (~107.6M rows)
        |
        +--> 02_spark/scope_extract.py --> report_drug_scope (15 drugs)
        |         |
        |         +--> mongo_staging --> 05_mongodb/mongo_slim.py --> MongoDB (raw reports)
        |
        v
Star-schema warehouse + PRR/ROR signals          [Yuewen Wei]
MySQL operational schema (review workflow)        [Yuan Chen]
ChromaDB RAG label checker + Streamlit app        [Zhu Zijing]
Reviewer decisions -> MySQL -> Sqoop -> warehouse (closed loop)
```

---

## Repository layout

| Folder | Contents | Owner |
|---|---|---|
| `01_ingest/` | manifest check, pilot run, bronze download | Muhammad Suhail |
| `02_spark/` | bronze reconciliation, silver tables, drug scope tagging | Muhammad Suhail |
| `03_warehouse/` | star schema, gold marts, PRR/ROR signals, analytics queries and results | Yuewen Wei |
| `04_mysql/` | *operational schema, review workflow (to be added)* | Yuan Chen |
| `05_mongodb/` | slimmed raw-report extract; *loader (to be added)* | Muhammad Suhail / Yuan Chen |
| `06_rag/` | *label chunking, ChromaDB, evaluation (to be added)* | Zhu Zijing |
| `07_app/` | *Streamlit app (to be added)* | Zhu Zijing |
| `config/` | `scope_drugs.csv` (shared drug list) | team |
| `data/sample/` | 500-report FAERS sample for local testing | Muhammad Suhail |
| `logs/` | run logs and count files used in the report | Muhammad Suhail |

---

## Data

- Source: openFDA drug adverse event bulk downloads (https://open.fda.gov/data/downloads/), FAERS 2016 Q1 to 2025 Q4.
- Each download file is one large JSON document with up to 12,000 reports.
- Size: 1,173 files, about 80 GB zipped, 13,836,635 reports.
- A 500-report sample is in `data/sample/faers_sample_2024q1.jsonl.gz` (one JSON report per line).
- The full data is not in the repo. It is in S3 (`s3://isom671-faers-suhail/`), and team members have read-only access through a bucket policy.

---

## Data engineering pipeline (Muhammad Suhail)

### Environment

- Local: Python 3 (Anaconda) for the manifest check.
- AWS EMR 7.14.0 (Spark 3.5, Hadoop 3.4), 1 primary + 2 core nodes, m5.xlarge.
- On the primary node: `pip3 install --user ijson requests pandas boto3`
- The scripts use the bucket `isom671-faers-suhail`. To run in another account, change `BUCKET` / `BASE` at the top of each script.
- No credentials are stored in this repo. On EMR, boto3 and Spark use the cluster's instance role.

### Steps

| # | Where | Command | What it does |
|---|---|---|---|
| 1 | laptop | `python 01_ingest/check_faers_manifest.py` | lists every openFDA file with its record count and size, then saves `faers_manifest.csv` |
| 2 | laptop | `python 01_ingest/pilot_one_file.py` | downloads and converts one file to measure speed, and saves the 500-report sample |
| 3 | EMR | `nohup python3 download_faers.py > download.log 2>&1 &` | downloads all files and writes bronze JSON Lines to S3 (skips files already there, so it can be re-run) |
| 4 | EMR | `spark-submit bronze_check.py` | compares report counts per quarter in bronze with the manifest |
| 5 | EMR | `spark-submit silver_flatten.py` | builds the three silver Parquet tables and flags the latest report version |
| 6 | EMR | `aws s3 cp scope_drugs.csv s3://isom671-faers-suhail/config/scope_drugs.csv` then `spark-submit scope_extract.py` | tags the 15 study drugs (`report_drug_scope`) and counts reports per drug |
| 7 | EMR | `python3 mongo_slim.py` | makes the smaller MongoDB extract (keeps the drug names, drops the openFDA code lists) |

Before step 3 on a new cluster: `sudo mkdir -p /mnt/tmp/faers && sudo chown hadoop /mnt/tmp/faers`

### S3 layout

```
s3://isom671-faers-suhail/
  bronze/faers/year=YYYY/quarter=Qn/drug-event-XXXX-of-YYYY.jsonl.gz
  silver/        report, report_drug, report_reaction, report_drug_scope   (2024-2025)
  silver_full/   report, report_drug, report_reaction, report_drug_scope   (2016-2025)
  mongo_staging/faers_raw_scope/        raw in-scope reports (2024-2025)
  mongo_staging/faers_raw_scope_slim/   same reports, openFDA code lists removed
  config/scope_drugs.csv
  logs/
```

### Silver tables

| Table | Grain | Key columns |
|---|---|---|
| `report` | one row per report | safetyreportid, safetyreportversion, is_latest_version, receive_date, serious + 6 seriousness flags, reporter_type, age_years, sex, n_drugs, n_reactions |
| `report_drug` | one row per drug on a report | safetyreportid, drug_seq, drug_role (1 suspect, 2 concomitant, 3 interacting), product_name, active_substance, generic_name, brand_name |
| `report_reaction` | one row per reaction | safetyreportid, reaction_pt (MedDRA preferred term), reaction_outcome |
| `report_drug_scope` | one row per study-drug mention | safetyreportid, drug_role, ingredient, brand, drug_class, is_pfizer |

All tables are partitioned by `year` and `quarter` (the openFDA file quarter). For trends over time, use `receive_date`.

### Results

| Layer | Size | Rows | Run time |
|---|---|---|---|
| Source (openFDA zips) | ~80 GB | 13,836,635 reports | - |
| Bronze (gzip JSON Lines) | 67.4 GiB | 13,836,635 reports | Python, 3 parallel workers per node |
| Silver 2024-2025 (`silver/`) | 280.5 MiB | 2.73M reports, 11.57M drug rows, 8.61M reaction rows | 4.7 min |
| Silver 2016-2025 (`silver_full/`) | - | 13.84M reports, 53.16M drug rows, 40.64M reaction rows | 15.9 min |
| Drug scope (`silver_full/report_drug_scope`) | - | 1,318,702 rows | 1.6 min |
| MongoDB extract | 7.6 GB -> 1.7 GB of JSON | 139,061 reports | 2.1 min |

### Validation

- Every bronze file: reports written = reports listed in the openFDA manifest (0 mismatches).
- `bronze_check.py`: all 40 quarters match the manifest. 13,836,635 in the manifest, 13,836,635 in bronze, 0 quarters differ (`logs/bronze_check/`).
- Silver: Spark read 13,836,635 reports, the same number as bronze. 0 missing receive dates, 0 reports without a drug.
- Each safetyreportid appears once across all 10 years (openFDA publishes only the latest version of a case), so `is_latest_version` is true for every row.
- All 15 study drugs are found, with 3,460 to 153,382 suspect reports each over 2016-2025 (`logs/scope_counts_full/`).

### Challenges

- AWS@Emory did not allow m5.2xlarge, so the cluster uses m5.xlarge with 3 download workers.
- File sizes vary about 70 times (3.5 MB to 227 MB) for the same 12,000 reports, so download times per file varied a lot.
- EMR clusters were shut down about every 4 hours. Because the loader skips files already in S3, each restart continued where it stopped, and the reconciliation shows no reports were lost or duplicated.
- The raw MongoDB extract was 7.6 GB. Removing the openFDA code lists (NDC, SPL, UNII, RxCUI) cut it to 1.7 GB without changing the report content.
- 44% of reports have no patient age.
- Report counts are not rates of harm. Several drugs (Paxlovid, Lagevrio, Rinvoq, Nubeqa, Erleada) launched during the window, so their early quarters have no reports.

---

## Warehouse and signal detection (Yuewen Wei)

Scores every drug-reaction pair per quarter, builds the star schema on S3, registers it as
Spark SQL external tables, and runs the decision queries behind the report's insight numbers.
Code is in `03_warehouse/`; saved query outputs are in `03_warehouse/results/`.

### Method

- **Population:** latest case version only; suspect drugs only (`drug_role = 1`); a drug or
  reaction listed twice on one report counts once; blank reaction terms are dropped.
- **Drug names:** the 15 study drugs use the upper-case ingredient from `report_drug_scope`
  (e.g. `APIXABAN`, `NIRMATRELVIR/RITONAVIR`); all other drugs use the generic name, or the
  product name when the generic name is missing.
- **Quarter:** the openFDA file quarter (the silver `year` / `quarter` partitions).
- **2x2 table** per drug x reaction x quarter: a = reports with the drug and the reaction,
  b = drug without the reaction, c = reaction without the drug, d = neither, n = a+b+c+d.
- **Metrics:** PRR = (a/(a+b)) / (c/(c+d)); ROR = ad/bc with 95% CI
  exp(ln ROR ± 1.96·sqrt(1/a + 1/b + 1/c + 1/d)); chi-square with Yates correction.
- **Signal flag (Evans):** a ≥ 3, PRR ≥ 2 and chi-square ≥ 4. It is a screening flag, not a finding.
- **Top signals for the label checker:** latest quarter (2025 Q4), flagged, a ≥ 5, with
  non-medical terms (e.g. product issues, medication errors) and the drug's own indication
  (e.g. COVID-19 for Paxlovid) removed; ranked within each drug by a, then by the ROR lower
  bound; top 10 per drug.

### Star schema

| Table | Grain | Notes |
|---|---|---|
| `fact_report_reaction` | report x suspect drug x reaction | factless fact (the measure is the row count); partitioned by year / quarter |
| `signal_quarter` | drug x reaction x quarter | a, b, c, d, n, PRR, ROR + 95% CI, chi-square, `is_signal`; partitioned by year / quarter |
| `dim_date` | day | receipt date, year, quarter, month |
| `dim_drug` | drug | brand, class, `is_pfizer`, `in_scope` |
| `dim_reaction` | MedDRA preferred term | |
| `dim_patient` | age group x sex | age above 120 treated as unknown |
| `dim_reporter` | reporter type | `is_health_professional` |
| `dim_seriousness` | combination of the 7 seriousness flags | `most_severe` outcome |

A review fact table will be added once the reviewer decisions are exported from MySQL with Sqoop.

### Environment

- Local tests: Python 3.11, PySpark 3.5, OpenJDK 17
  (`conda create -n pfizer python=3.11 pyspark=3.5 openjdk=17 -c conda-forge`).
- AWS EMR 7.14.0 (Spark 3.5), 1 primary + 2 core nodes, m5.xlarge. The cluster has only a
  private IP, so connect over the Emory VPN.
- Input: `s3://isom671-faers-suhail/silver_full/`. Output: `s3://isom671-faers-gold-wes/gold/`
  (team members have read access through a bucket policy).
- The scripts hold local paths (`data/silver_local`, `data/gold_local`); step 3 switches them to S3.

### Steps

Replace `<key>.pem` and `<primary-private-ip>` with your own key file and the primary node's private IP.

| # | Where | Command | What it does |
|---|---|---|---|
| 1 | laptop | `cd 03_warehouse && python test_signal_math.py` | checks the signal SQL against hand-computed 2x2 tables (18 checks, 5 deliberate traps) |
| 2 | laptop | `scp -i <key>.pem 03_warehouse/*.py 03_warehouse/*.sql hadoop@<primary-private-ip>:~/pfizer/` | copies the code to the cluster (create the folder first with `ssh ... "mkdir -p ~/pfizer"`) |
| 3 | EMR | see the `sed` command below | points the three jobs at the S3 input and output |
| 4 | EMR | `spark-submit gold_signals.py` | builds `gold/signal_quarter` and prints its checks |
| 5 | EMR | `spark-submit build_marts.py` | builds the three marts for MySQL and `top_signals` (+ one CSV) for the label checker |
| 6 | EMR | `spark-submit build_dims_facts.py` | builds the 6 dimensions and the fact table, and cross-checks the fact against `signal_quarter` |
| 7 | EMR | `spark-sql -S -f ddl_star_schema.sql` | registers the 8 tables in database `pfizer_dw` and prints their row counts |
| 8 | EMR | `spark-submit run_analytics.py > results/analytics_output.txt 2> results/analytics_spark.log` | runs the 10 queries in `analytics_queries.sql` and saves each result as `results/Qn.csv` |

Step 3:

    cd ~/pfizer
    sed -i 's#data/silver_local#s3://isom671-faers-suhail/silver_full#; s#data/gold_local#s3://isom671-faers-gold-wes/gold#' gold_signals.py build_marts.py build_dims_facts.py

Steps 4 to 6 must run in this order. To keep them running if the SSH session drops:

    setsid nohup bash -c "spark-submit gold_signals.py > gold_log.txt 2>&1; spark-submit build_marts.py > marts_log.txt 2>&1; spark-submit build_dims_facts.py > dims_log.txt 2>&1" < /dev/null > /dev/null 2>&1 &

Step 7 is needed again on every new cluster, because the Hive metastore is lost when EMR shuts down (the data on S3 stays).

### Gold layout

    s3://isom671-faers-gold-wes/gold/
      signal_quarter/          year=YYYY/quarter=Qn/
      fact_report_reaction/    year=YYYY/quarter=Qn/
      dim_date/  dim_drug/  dim_reaction/  dim_patient/  dim_reporter/  dim_seriousness/
      mart_current_signals/  mart_kpi_quarter/  mart_competitor/
      top_signals/  top_signals_csv/

### Results (2016-2025)

| Output | Rows | Run time |
|---|---|---|
| `signal_quarter` | 14,187,784 drug-reaction-quarter pairs; 2,930,322 (20.7%) meet the Evans screen | 4 min 14 s |
| `mart_current_signals` / `mart_kpi_quarter` / `mart_competitor` | 11,044 / 516 / 201,965 | 1 min 10 s (with `top_signals`) |
| `top_signals` | 139 (14 drugs; Lagevrio has no qualifying signal in 2025 Q4) | |
| `fact_report_reaction` + 6 dimensions | 85,775,392 fact rows | 4 min 5 s |
| Storage | silver_full 1.3 GiB, gold 1.4 GiB | |

On 2024-2025 only, the signal job scored 3,462,735 pairs in 2 min 26 s: about 5 times the data took about 1.7 times as long.

### Validation

- Unit test: 18/18 checks pass, locally and on EMR. The traps cover an old case version, a concomitant drug, a drug listed twice, a brand-only drug name and a blank reaction term.
- Every `signal_quarter` row has a + b + c + d = n and no negative cell.
- Counting `fact_report_reaction` rows per drug x reaction x quarter gives the same a as `signal_quarter` for all 14.2M pairs (0 mismatches).
- The study-drug matching misses nothing: a broad search for rivaroxaban in names, generic names and active substances finds the same 7,852 rows as `report_drug_scope`.
- Known safety profile recovered: apixaban + GI haemorrhage is flagged in all 40 quarters; Ibrance's top signal is white blood cell count decreased, Paxlovid's is dysgeusia.
- `EXPLAIN` on `signal_quarter WHERE year = 2025 AND quarter = 'Q2'` reads 1 of 40 partitions and 4 of 16 columns (`results/explain_partition_pruning.txt`).

### Challenges

- The Evans flag fires for 20.7% of pairs, and the share rose from 13.8% (2016) to 26.4% (2025), so the flag only screens; reviewers work from the ranked top-signal list.
- Ranking by the ROR lower bound put rare terms from a few multi-reaction reports first (e.g. brachydactyly for apixaban, 9 reports, PRR 1,363), so the list ranks by report count.
- The cross-check between the fact table and `signal_quarter` found one pair that differed, caused by a blank reaction term; blank terms are now dropped in both.
- Outside the 15 study drugs, a product with several generic names keeps them joined (e.g. `METHOTREXATE|METHOTREXATE SODIUM`), so the same substance can appear under more than one name.
- FAERS has no count of treated patients: PRR and ROR describe reporting patterns, not incidence or causation.

## Operational database and MongoDB (Yuan Chen)

*To be added: MySQL schema, review workflow, MongoDB loading and indexes, Sqoop step, how to run.*

## RAG label checker and app (Zhu Zijing)

*To be added: label sources and chunking, ChromaDB and models, evaluation, Streamlit app, deployment and production URL.*

---

## AI use

*To be agreed by the team and kept consistent with the report's AI-use statement.*
