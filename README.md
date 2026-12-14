# Pfizer Signal Desk: Label-Aware Drug Safety Surveillance on FAERS (FDA Adverse Event Reporting System)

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
S3 bronze: gzip JSON Lines, year=/quarter=        68.0 GiB, 13,836,635 reports
        |
        v   02_spark/silver_flatten.py   (Spark SQL on EMR)
S3 silver_full: Parquet report / report_drug / report_reaction   (1.3 GiB, ~107.6M rows)
        |
        +--> 02_spark/scope_extract.py --> report_drug_scope (15 drugs)
        |         |
        |         +--> mongo_staging/faers_raw_scope --> 05_mongodb/load_mongo.py --> MongoDB (139,061 raw reports)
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
| `02_spark/` | bronze reconciliation, silver tables, drug scope tagging, Spark SQL tables and benchmark, MapReduce vs Spark, Structured Streaming demo | Muhammad Suhail |
| `03_warehouse/` | star schema, gold marts, PRR/ROR signals, analytics queries and results | Yuewen Wei |
| `04_mysql/` | operational schema, mart loader (Spark JDBC), review workflow | Yuan Chen |
| `05_mongodb/` | slimmed raw-report extract; MongoDB loader and queries | Muhammad Suhail / Yuan Chen |
| `06_rag/` | FDA label fetching and chunking, embeddings and retrieval stage, label checker, batch runs and retrieval scoring (setup in `06_rag/README.md`) | Zhu Zijing |
| `07_app/` | Streamlit app: Label Review page, and the Overview, Signal Explorer and Data Quality pages | Zhu Zijing / Yuewen Wei |
| `08_orchestration/` | Airflow DAG that runs the data-engineering steps in order, the script that starts Airflow on EMR, and the Sqoop write-back script | Muhammad Suhail / Yuan Chen |
| `docs/exhibits/` | report exhibits: A01 system architecture (Muhammad Suhail), B01–B13 ER model, MySQL, MongoDB, JDBC and Sqoop (Yuan Chen), C01–C06 star schema and app screenshots (Yuewen Wei) | team |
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
| 7 | EMR | `python3 mongo_slim.py` | makes a smaller copy of the MongoDB extract (keeps the drug names, drops the openFDA code lists); MongoDB was loaded from the full extract, `faers_raw_scope/` |
| 8 | EMR | `spark-submit tables_benchmark.py` | registers the silver_full tables as `faers.report`, `faers.report_drug`, ... in Spark SQL and times the same query on bronze JSON and silver Parquet (run it again on each new cluster, since the table definitions live in the cluster's metastore) |
| 9 | EMR | `pip3 install --user mrjob` then `python3 mr_reaction_count.py -r hadoop --output-dir hdfs:///user/hadoop/mr_reactions 's3://isom671-faers-suhail/bronze/faers/year=2025/quarter=*/*.jsonl.gz'` | MapReduce (mrjob on Hadoop) count of reports per reaction term in 2025; time it and save the seconds in `mr_seconds.txt` |
| 10 | EMR | `spark-submit spark_reaction_count.py` | the same count in Spark SQL, compared term by term with the MapReduce output |
| 11 | EMR | `bash start_airflow.sh`, then trigger `faers_pipeline` in the Airflow UI | runs steps 3 to 6 and 8 as one Airflow DAG (see "Orchestration with Airflow" below) |
| 12 | EMR | `spark-submit streaming_monitor.py`, with `drop_files.sh` in a second terminal, then `spark-submit streaming_check.py` | Structured Streaming demo on new files (see "Structured Streaming demo" below) |

Before step 3 on a new cluster: `sudo mkdir -p /mnt/tmp/faers && sudo chown hadoop /mnt/tmp/faers`

### S3 layout

```
s3://isom671-faers-suhail/
  bronze/faers/year=YYYY/quarter=Qn/drug-event-XXXX-of-YYYY.jsonl.gz
  silver/        report, report_drug, report_reaction, report_drug_scope   (2024-2025)
  silver_full/   report, report_drug, report_reaction, report_drug_scope   (2016-2025)
  mongo_staging/faers_raw_scope/        raw in-scope reports (2024-2025)
  mongo_staging/faers_raw_scope_slim/   same reports, openFDA code lists removed
  streaming/landing/     files for the streaming demo (copies of 2025 Q4 bronze files)
  streaming/checkpoint/  offsets and state of the streaming query (checkpoint_alerts/ for the alert query)
  streaming/death_alerts/  death-alert review queue written by the stream (Parquet)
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
| Bronze (gzip JSON Lines) | 68.0 GiB | 13,836,635 reports | about 1.5 h for 2024-2025 (3 parallel workers); 2016-2023 over several restarts |
| Silver 2024-2025 (`silver/`) | 280.5 MiB | 2.73M reports, 11.57M drug rows, 8.61M reaction rows | 4.7 min |
| Silver 2016-2025 (`silver_full/`) | 1.30 GiB | 13.84M reports, 53.16M drug rows, 40.64M reaction rows | 15.9 min |
| Drug scope (`silver_full/report_drug_scope`) | 0.01 GiB | 1,318,702 rows | 1.6 min |
| MongoDB extract (`faers_raw_scope/`, loaded into MongoDB) | 7.6 GB of JSON (1.96 GiB gzipped) | 139,061 reports | - |
| Slim copy (`faers_raw_scope_slim/`) | 1.7 GB of JSON (0.16 GiB gzipped) | 139,061 reports | 2.1 min |

### Query speed (Spark SQL tables)

Same question (reports and deaths per year) on the raw JSON and on the silver Parquet, run with `tables_benchmark.py` twice, on two different clusters:

| Query | Bronze JSON (68 GiB) | Silver Parquet | Speed-up | Same answer |
|---|---|---|---|---|
| All 10 years, run 1 | 384.2 s | 2.9 s | 133.5x | yes |
| All 10 years, run 2 (Airflow) | 384.5 s | 2.5 s | 153.2x | yes |
| One quarter (2025 Q4), run 1 | 14.6 s | 0.7 s | 19.9x | yes |
| One quarter (2025 Q4), run 2 (Airflow) | 14.6 s | 0.7 s | 20.3x | yes |

The JSON times are almost the same in both runs. The Parquet query takes only 2 to 3 seconds, so a few tenths of a second change the ratio, which is why we report it as about 130 to 150 times faster. For the one-quarter query, the Spark plan shows `PartitionFilters: (year = 2025), (quarter = Q4)` and only the `year=2025/quarter=Q4` folder is read (`logs/benchmark/`, `logs/airflow_step6.log`).

### MapReduce vs Spark

Same count (reports per reaction term, all 1,386,644 reports of 2025) with mrjob on Hadoop and with Spark SQL:

| Engine | Run time | Reaction terms | Report-term pairs |
|---|---|---|---|
| MapReduce (mrjob, Hadoop streaming) | 473 s | 16,515 | 4,359,951 |
| Spark SQL | 69 s | 16,515 | 4,359,951 |

Both engines give the same count for every term (0 differences). Spark is about 7 times faster here: its JSON reader parses only the reaction field inside the JVM, while the Python mapper parses every full report, and MapReduce writes its intermediate data to disk. The combiner kept the MapReduce shuffle to 449,209 records (about 7 MB). Logs: `logs/mr.log`, `logs/spark_reaction.log`, `logs/mr_vs_spark/`.

### Orchestration with Airflow (`08_orchestration/`)

`faers_pipeline_dag.py` runs the pipeline as one Airflow DAG on the EMR primary node. Each task is a `BashOperator` that calls one of the scripts above:

```
check_inputs >> load_bronze >> check_bronze >> build_silver >> tag_study_drugs >> register_tables_and_benchmark
```

- Scheduled `@quarterly`, because openFDA adds new FAERS data once a quarter. `catchup=False`, 1 retry after 5 minutes.
- `check_bronze` is a quality gate: `bronze_check.py` exits with an error if any quarter differs from the manifest, so nothing after it runs.
- `load_bronze` only downloads files that are not in S3 yet, and stops early if bronze is already complete, so the DAG can be run again safely.

How to run (Airflow 3, as in the course lab Hadoop IV):

1. Copy the scripts, `faers_manifest.csv`, `scope_drugs.csv` and `faers_pipeline_dag.py` to `~/faers/` on the primary node, and install the loader packages (`pip3 install --user ijson requests pandas boto3`).
2. On the primary node: `bash start_airflow.sh` (installs Airflow if needed, sets the settings below and starts `airflow standalone` in the background).
3. On the laptop: `ssh -L 8086:localhost:8085 <primary node>`, then open http://localhost:8086, turn `faers_pipeline` on and click Trigger.

To run one task on its own (for example after a cluster shutdown), without the web UI:

```
airflow db migrate
airflow dags reserialize
airflow tasks test faers_pipeline register_tables_and_benchmark 2026-12-04
```

Run on 4 December 2026 (Airflow 3.0.6, EMR 7.14, 1 primary + 2 core m5.xlarge):

| Task | Result | Time |
|---|---|---|
| `check_inputs` | all scripts and input files present | 11 s |
| `load_bronze` | 0 files to process, 1,173 already in S3 ("Bronze is already complete") | 5 s |
| `check_bronze` | 13,836,635 reports in the manifest and in bronze, 0 quarters differ | 5 min 17 s |
| `build_silver` | 13,836,635 / 53,163,651 / 40,635,804 rows, the same as the manual run | 16.2 min |
| `tag_study_drugs` | 1,318,702 rows in `report_drug_scope`, the same as the manual run | 1.6 min (Spark job) |
| `register_tables_and_benchmark` | 4 tables with 40 partitions each; 384.5 s on JSON vs 2.5 s on Parquet, same answer | 8.0 min |

The first five tasks ran in one DAG run. The AWS@Emory schedule shut the cluster down during the sixth task, so it was run on its own on a new cluster with `airflow tasks test` (`logs/airflow_step6.log`).

Settings we needed on EMR (all in `start_airflow.sh`):

| Setting | Why |
|---|---|
| `AIRFLOW__API__PORT=8085` and `AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://localhost:8085/execution/` | EMR already uses port 8080. Airflow 3 tasks report back to the Airflow server over HTTP, so they must be told the new port, or they stay queued. |
| `AIRFLOW__API_AUTH__JWT_ISSUER=airflow` | the web page failed with "Issuer (iss) must be a string" with the PyJWT version that pip installed |
| `AIRFLOW__EXECUTION_API__JWT_EXPIRATION_TIME=7200` and `AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT=1800` | `build_silver` runs about 16 minutes. With the default 10-minute task token, Airflow decided the task had died and started a retry while the first Spark job was still running, so two copies competed for the cluster. |

### Structured Streaming demo (`02_spark/streaming_*.py`)

To show how new FAERS files could be processed as they arrive, `streaming_monitor.py` runs a Spark Structured Streaming query on a landing folder (`s3://isom671-faers-suhail/streaming/landing/`). `drop_files.sh` copies real 2025 Q4 bronze files into that folder, one per minute. The stream:

- reads one new file per micro-batch (`maxFilesPerTrigger` = 1, trigger every 20 seconds), with an explicit schema;
- finds the study drugs listed as suspect on each report (the same name search as `scope_extract.py`, one check per drug, so a report counts once per drug), joins the static drug list and keeps running totals per drug: suspect reports, serious reports and deaths (`outputMode("complete")`);
- prints the table after every batch and saves it to `logs/streaming_counts/` (`foreachBatch`), and keeps its offsets and state in a checkpoint folder on S3;
- runs a second query on the same stream, a death-alert review queue: every new report where a Pfizer study drug is a suspect and the patient died is appended to `streaming/death_alerts/` (Parquet file sink, `outputMode("append")`, its own checkpoint), with the report id, receive date, drug, reactions and source file.

How to run (on the primary node, from the folder with the scripts):

```
aws s3 rm --recursive s3://isom671-faers-suhail/streaming/ --only-show-errors   # start clean
bash drop_files.sh 1 2                                                         # first two files
spark-submit streaming_monitor.py 2> streaming_spark.log | tee streaming.log
bash drop_files.sh 3 5                       # in a second terminal, while the stream runs
spark-submit streaming_check.py 2> /dev/null | tee streaming_check.log      # after stopping the stream (Ctrl+C)
```

Run on 4 December 2026 (EMR 7.14, 1 primary + 2 core m5.xlarge), files 1 to 6 of the 29 files of 2025 Q4, 12,000 reports each:

| Batch | Files read so far | Eliquis | Xeljanz | Rinvoq | Ibrance |
|---|---|---|---|---|---|
| 0 | 1 | 205 | 130 | 68 | 68 |
| 1 | 2 | 262 | 251 | 139 | 142 |
| 2 | 3 | 337 | 388 | 228 | 215 |
| 3 | 4 | 415 | 517 | 309 | 284 |
| 4 | 5 | 495 | 650 | 399 | 343 |
| 5 (after a restart) | 6 | 825 | 727 | 459 | 450 |
| Batch recount of the same 6 files | 6 | 825 | 727 | 459 | 450 |

(suspect reports per drug; the full tables for all 15 drugs are in the logs). Each file was counted before the next one arrived a minute later. We ran the demo twice from a clean start, the second time with the alert query added, and got the same numbers both times.

- Restart: the stream was stopped after batch 4 and file 6 was added. When it started again it continued with batch 5 and the totals carried on from batch 4, because the checkpoint records which files were already read.
- Check: `streaming_check.py` counts the same 6 files (72,000 reports) again as a normal batch job. Suspect, serious and death counts are the same for all 15 drugs (0 differences).
- Death alerts: 335 alerts in the queue (Xeljanz 176, Eliquis 126, Ibrance 29, Xtandi 3, Paxlovid 1), the same 335 that the batch job finds, with 0 duplicates after the restart and 0 missing.
- Logs: `logs/streaming.log`, `logs/streaming_restart.log`, `logs/streaming_check.log`.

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
- The raw MongoDB extract was 7.6 GB. Removing the openFDA code lists (NDC, SPL, UNII, RxCUI) cut it to 1.7 GB without changing the report content. MongoDB was loaded from the full extract, so it keeps every field.
- 44% of reports have no patient age.
- Report counts are not rates of harm. Several drugs (Paxlovid, Lagevrio, Rinvoq, Nubeqa, Erleada) launched during the window, so their early quarters have no reports.
- In Airflow, the 16-minute silver job outlived the default 10-minute task token, so Airflow started a second copy of the job while the first one was still running. Raising the token lifetime fixed it, and the next run built silver once, with the same counts as before.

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

The Sqoop export and cross-account read access were verified. The review fact table remains a documented design rather than an implemented table.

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

## Operational databases: MySQL, MongoDB and Sqoop (Yuan Chen)

MySQL stores the normalized drug master and reviewer workflow in `pfizer_safety`. MongoDB stores nested FAERS reports for case drill-down. Spark JDBC loads the dashboard marts and prioritized signals from Part C, and Sqoop sends reviewer decisions back to S3.

### MySQL setup and Spark JDBC

1. On MySQL 8.4, execute `04_mysql/setup_local.sql` as a database administrator in Workbench (or `mysql -u root -p < 04_mysql/setup_local.sql` from a shell supporting input redirection). This creates the operational schema and seeds products and synthetic reviewers. Create a dedicated loader account; for the tested SSH-tunnel setup, run:

   ```sql
   CREATE USER 'pfizer_loader'@'localhost' IDENTIFIED BY RANDOM PASSWORD;
   GRANT SELECT, INSERT, UPDATE, DELETE, CREATE, DROP, ALTER, INDEX
   ON pfizer_safety.* TO 'pfizer_loader'@'localhost';
   ```

   Save the generated password securely. For production, use the actual authorized source host and private network configuration rather than exposing MySQL publicly.
2. On the Ubuntu EC2 processing host, use an IAM instance profile with read access to `s3://isom671-faers-gold-wes/gold/`. With Java 17 installed, run from the repository root:

   ```bash
   python3 -m venv ~/pfizer_env
   source ~/pfizer_env/bin/activate
   pip install boto3 pyspark==3.5.8 mysql-connector-python pymongo
   mkdir -p ~/jdbc
   curl -fL https://repo.maven.apache.org/maven2/com/mysql/mysql-connector-j/8.4.0/mysql-connector-j-8.4.0.jar -o ~/jdbc/mysql-connector-j-8.4.0.jar
   ```

   For local development, open a reverse SSH tunnel from the MySQL computer to the processing host: `ssh -N -o ExitOnForwardFailure=yes -R 127.0.0.1:13306:127.0.0.1:3306 -i <key.pem> ubuntu@<EC2-private-IP>`. Keep it open. For production, set `MYSQL_HOST`, `MYSQL_PORT` (normally 3306), `MYSQL_USER` and `MYSQL_JDBC_JAR` as needed; the loader uses `pfizer_safety` and prompts for the password if `MYSQL_PASSWORD` is unset.

   ```bash
   set -o pipefail
   python -u 04_mysql/load_marts.py 2>&1 | tee load_marts_fast.log
   ```

   Use the optimized loader with `rewriteBatchedStatements=true` in the JDBC URL. It validates staging counts, publishes the three marts and upserts operational signals without replacing reviewer records. Run `04_mysql/seed_cases.sql` after loading and `04_mysql/verify_setup.sql` to check the initial schema/seed data. For a fresh development database only, `04_mysql/test_review_workflow.sql` creates one clearly synthetic decision for the Sqoop demonstration; do not run repeatedly or use it to overwrite live case states.

### MongoDB setup and import

On the EC2 host, use MongoDB 8.0 (the tested installation required a patch upgrade for kernel compatibility). Keep it bound to localhost for development. Create an admin account, then an application account `pfizer_app` with `readWrite` on `pfizer_safety`, and enable authorization in `/etc/mongod.conf`. Create `faers_reports`, `drug_labels` and `rag_audit_log` in that database. For production, use private networking, authenticated access and appropriate network restrictions. The EC2 role needs S3 read access to `s3://isom671-faers-suhail/mongo_staging/faers_raw_scope/`.

```bash
source ~/pfizer_env/bin/activate
set -o pipefail
python -u 05_mongodb/load_mongo.py | tee mongo_import.log
mongosh -u pfizer_app --authenticationDatabase pfizer_safety --file 05_mongodb/mongo_queries.js --password | tee mongo_queries.log
```

The Python loader prompts for the MongoDB password if `MONGO_PASSWORD` is unset. It streams gzip JSON Lines, preserves nested drug/reaction arrays and uses report IDs as `_id` for upserts. Default expected count: 139061. `MONGO_HOST`, `MONGO_PORT`, `MONGO_USER`, `FAERS_BUCKET`, `FAERS_PREFIX` and `FAERS_EXPECTED_COUNT` are configurable. The query script creates lookup indexes and runs report-level aggregations. FDA label and RAG integration has been completed and verified in the development environment.

### FDA label and RAG integration

Run the following loaders from the repository root on the EC2 processing host:

```bash
source ~/pfizer_env/bin/activate
python -u 05_mongodb/load_labels.py
python -u 05_mongodb/load_labels.py --apply
python -u 05_mongodb/load_rag_results.py
python -u 05_mongodb/load_rag_results.py --apply
```

Verified development results:

| Metric | Result |
|---|---:|
| MySQL label records | 17 |
| MongoDB label documents | 17 |
| Products covered | 15/15 |
| RAG questions matched | 28/28 |
| MongoDB RAG audit documents | 56 |
| Labeled signals | 12 |
| Uncertain signals | 14 |
| Pending signals | 113 |
| Configuration agreement | 92.9% |

Two disagreements were retained in MongoDB without updating MySQL.
Human evaluation and production deployment remain pending.


### Sqoop write-back

On an EMR 6.15.0 primary node with Hadoop and Sqoop 1.4.7, install Connector/J 8.4.0 into `/usr/lib/sqoop/lib/` (same Maven URL above). For local MySQL, establish the same reverse tunnel to the primary node using the `hadoop` SSH user; for production use the private MySQL endpoint and appropriate credentials. Run interactively, without piping Sqoop output, so `-P` can prompt for the password:

```bash
bash 08_orchestration/sqoop_review_decisions.sh
```

The script defaults to local MapReduce mode and uses one mapper so the loopback tunnel is reachable. Set `MYSQL_HOST`, `MYSQL_PORT`, `MYSQL_USER`, `MYSQL_DATABASE`, and `S3_DEST` as needed. The EMR role must have write access to the destination. The tested manual Sqoop command extracted one synthetic decision and the S3 upload was verified; the packaged wrapper should be tested when deployed. The export is a headerless TSV with columns `decision_id`, `case_id`, `reviewer_id`, `decision`, `comments`, `decision_at`. The default export overwrites the existing S3 object on rerun.

Output: `s3://aws-logs-994185520578-us-east-1/pfizer/review_decisions/review_decisions.tsv` (Part C confirmed cross-account read access).

### Measured development results

| Metric | Result | Evidence |
|---|---:|---|
| Operational tables / total after marts | 11 / 14 | schema and Sqoop list-tables |
| Products / reviewers | 15 / 6 | seed count query |
| `mart_competitor` | 201,965 | load_marts_fast.log |
| `mart_current_signals` | 11,044 | load_marts_fast.log |
| `mart_kpi_quarter` | 516 | load_marts_fast.log |
| Prioritized operational `signal` | 139 | load_marts_fast.log |
| Total loaded rows across four targets | 213,664 | load_marts_fast.log |
| Optimized JDBC elapsed time | 78.10 s | load_marts_fast.log |
| MongoDB source and destination reports | 139,061 / 139,061 | mongo_import.log |
| MongoDB import elapsed time | 322.43 s | mongo_import.log |
| MongoDB logical / allocated data size | 8.61 / 4.08 GiB | mongo_queries.log |
| Seeded review cases / synthetic decision | 20 / 1 | Workbench results |
| Sqoop retrieved / S3 object size | 1 / 100 bytes | Sqoop result and S3 listing |

The marts are based on Part C's 2016–2025 warehouse, while the tested MongoDB import uses the original 2024–2025 scoped extract. The operational signal table contains the prioritized subset (2025 Q4), not all warehouse signals. FAERS reporting counts do not establish incidence or causation. FDA label and RAG integration is verified in development. Production deployment remains pending. AI helped draft and troubleshoot code; the owner executed it and verified counts, joins, logs and the exported record.

## RAG label checker and Streamlit app (Zhu Zijing)

The label checker uses 17 openFDA documents covering the 15 study drugs. It chunks safety sections with the all-MiniLM-L6-v2 tokenizer and builds two ChromaDB collections. The 128- and 224-token budgets produced 2,124 and 998 chunks, respectively. Both collections returned three evidence passages for each of 28 questions drawn from Wes's 2025 Q4 ranked signals. The CPU checker selects an evidence passage with quantized Qwen2.5-0.5B-Instruct and attaches the verified quotation, source section, and label version. The CloudShell batch produced 56 checker outputs and saved them to S3.

### Reproduce on AWS CloudShell

Use Python 3.13 in CloudShell in `us-east-1`. Use an existing S3 bucket in your own AWS account with write access. The preparation step also reads the project's scope CSV and the retrieval step reads the ranked signals CSV from the team buckets.

Upload and extract the `aws_label_workflow` preparation package into the CloudShell home directory. Upload `aws_retrieval_stage.zip`, `label_checker.py`, `label_checker_cpu.py`, and `run_label_batch.py` into the same home directory. Set `TASK_BUCKET` to the name of your existing project bucket before running these commands.

```bash
cd ~/aws_label_workflow
bash cloudshell_run.sh "$TASK_BUCKET"
unzip -q ~/aws_retrieval_stage.zip -d .
bash retrieval_stage/run.sh "$TASK_BUCKET"
python3 ~/run_label_batch.py
```

The batch reuses compatible completed cases if it is interrupted. The batch run leaves `answers.jsonl` and `batch_summary.json` under the retrieval run's `checker_batch/` directory, and prints the corresponding S3 location.

### Score retrieval after reference review

Have both reviewers record their initial decisions independently. Resolve disagreements against the source labels and save the adjudicated references as a CSV. Use the matching retrieval run for the evidence-span metrics.

```bash
cd ~/aws_label_workflow
python3 retrieval_stage/score_retrieval.py \
  --run retrieval_runs/YOUR_RUN_ID \
  --references path/to/reference_questions_reviewed.csv
```

The scorer reports Hit@1, Hit@3, and MRR@3 for both chunk configurations. These metrics measure retrieval of the verified reference span on labeled cases. Score the checker decisions and citations separately. Human evaluation and final chunk-size selection are pending.

### Run the Streamlit review queue locally

The starter is in `07_app/` on the main branch. The included files contain the tested batch and corresponding label text.

```bash
cd 07_app
python -m pip install -r requirements.txt
python -m streamlit run streamlit_app.py
```

The shared entry point `07_app/streamlit_app.py` loads all four pages: Overview,
Signal Explorer, Data Quality and Label Review. The Label Review page displays
both checker outputs and links each cited claim to its label record. Team page
integration is complete.

## AWS deployment (Streamlit app)

Status: the deployed app is a **read-only preview**. It reads the CSV and JSONL
files packaged under `07_app/data/` and is not yet connected to RDS or MongoDB.
The shared `streamlit_app.py` entry point loads Overview, Signal Explorer,
Data Quality and Label Review; team page integration is complete.

Current deployment: **http://10.99.25.151:8501/**. All four pages were opened
successfully on 4 December 2026.

### Network constraints (AWS@Emory)

For the deployed course environment:

- There is no internet gateway or public subnet available to this deployment;
  the MGMT subnets are reserved for IT.
- Use Private subnet 1 or 2. Outbound traffic works; inbound access from the
  public Internet does not.
- Access uses the instance's private IP with the Emory VPN connected, as
  confirmed by the TA.

### Steps

1. Package the `07_app/` folder at the ZIP root, including its `data/`, `views/`,
   `.streamlit/` and `requirements.txt` files. Upload it to
   `s3://<bucket>/d/app/releases/<release>/07_app.zip`. The release prepared for
   this deployment is
   `s3://isom671-faers-inaya-414061810288/d/app/releases/20261204-preview/07_app.zip`.
2. In EC2, choose **Launch instance** with these settings:

   | Setting | Value |
   |---|---|
   | AMI | Amazon Linux 2023 |
   | Instance type | t3.medium |
   | Key pair | The existing team key pair |
   | Subnet | Private subnet 1 (not MGMT); Private subnet 2 is also available |
   | Auto-assign public IP | Disable |
   | Storage | 20 GiB gp3 |
   | IAM instance profile | EC2_student_role, with read access to the release in S3 |

3. Use these tested security-group inbound rules, with source `10.0.0.0/8`:
   TCP 22 for SSH and TCP 8501 for Streamlit. Check that the second rule's port
   range is **8501**, not **0**. This documents the course VPC/VPN setup.
4. Paste the following into **Advanced details > User data**. Change the bucket
   and release variables for a different release or AWS account. This is a
   first-boot setup script; later app updates use the commands below.

   ```bash
   #!/bin/bash
   exec > /var/log/user-data.log 2>&1
   set -euxo pipefail

   APP_BUCKET="isom671-faers-inaya-414061810288"
   APP_RELEASE="20261204-preview"

   dnf install -y python3.11 python3.11-pip unzip
   mkdir -p /opt/app
   cd /opt/app

   aws s3 cp "s3://${APP_BUCKET}/d/app/releases/${APP_RELEASE}/07_app.zip" app.zip --region us-east-1
   unzip -o app.zip

   python3.11 -m venv /opt/app/venv
   /opt/app/venv/bin/python -m pip install -r /opt/app/07_app/requirements.txt

   cat > /etc/systemd/system/streamlit.service <<'EOF'
   [Unit]
   Description=Streamlit Signal Desk
   After=network.target

   [Service]
   WorkingDirectory=/opt/app/07_app
   ExecStart=/opt/app/venv/bin/streamlit run streamlit_app.py --server.port 8501 --server.address 0.0.0.0 --server.headless true
   Restart=always
   RestartSec=5

   [Install]
   WantedBy=multi-user.target
   EOF

   systemctl daemon-reload
   systemctl enable --now streamlit
   ```

   Install application dependencies from the repository's `requirements.txt`.
   The current app uses Streamlit with pandas/Altair dependencies; a separate,
   unpinned `pip install streamlit pandas plotly` is not needed for these pages.
5. Allow about five minutes for package installation and startup, then copy the
   private IPv4 address from the instance page. If startup is still incomplete,
   inspect the service and user-data logs rather than relying on the wait time.
6. Connect to the Emory VPN and open `http://<private-ip>:8501/`.

### Verify

From Windows PowerShell on the VPN:

```powershell
Test-NetConnection 10.99.25.151 -Port 8501
```

Expect `TcpTestSucceeded : True`. On the EC2 instance:

```bash
sudo systemctl status streamlit --no-pager
curl --fail http://127.0.0.1:8501/_stcore/health
sudo tail -n 50 /var/log/user-data.log
```

A healthy Streamlit server returns `ok` from the health endpoint. Open all four
pages and test the drug/reaction filters, disagreement filter and FDA label links.

### Update the app

Upload a new ZIP with the same folder structure to a new S3 release prefix,
then run on the instance. Set `APP_RELEASE` to that uploaded release:

```bash
APP_BUCKET="isom671-faers-inaya-414061810288"
APP_RELEASE="YOUR_NEW_RELEASE"
sudo aws s3 cp "s3://${APP_BUCKET}/d/app/releases/${APP_RELEASE}/07_app.zip" /opt/app/app.zip --region us-east-1
sudo unzip -o /opt/app/app.zip -d /opt/app
sudo /opt/app/venv/bin/python -m pip install -r /opt/app/07_app/requirements.txt
sudo systemctl restart streamlit
sudo systemctl status streamlit --no-pager
curl --fail http://127.0.0.1:8501/_stcore/health
```

The initial User data setup creates files under `/opt/app` as root, so the update
commands use `sudo`. Reinstalling requirements also applies dependency changes.

### Operations and limits

- `systemctl enable --now streamlit` enables startup at boot. After a stop/start,
  the service starts when EC2 boots; stopping the instance still makes the app
  unavailable until the instance is started. The same instance retains its private
  IP across stop/start; a replacement instance may have a different address.
- The URL requires Emory VPN/network access to the private VPC.
- Label Review shows the top two available signals per drug from the 2025 Q4
  screening list: 28 of 139 signals across 14 drugs, with 56 checker outputs
  comparing the two chunk budgets.
- Signal Explorer shows 2025 Q4 only. Overview shows **annual reporting trends
  for 2016–2025**, plus cross-quarter summary comparisons; it does not provide
  an interactive quarterly trend chart.
- Live RDS/MySQL and MongoDB connections, review-decision write-back and on-demand
  model inference remain pending for the deployed app. Human-adjudicated checker
  accuracy and final chunk-size selection also remain pending.

### Troubleshooting

| Symptom | Checks |
|---|---|
| Browser reports connection refused | Check `sudo systemctl status streamlit`; the process may not have started yet. |
| Port 8501 times out | Check the VPN connection, private IP, instance state and security-group source/port rules. |
| `AccessDenied` in user-data.log | Check the instance role, bucket policy and release S3 path. |
| `ModuleNotFoundError` | Add the missing dependency to `07_app/requirements.txt`, reinstall requirements and restart the service. |
| Service fails after installation | Read `sudo journalctl -u streamlit -n 100 --no-pager` and `/var/log/user-data.log`. |

### Deployment AI assistance

These deployment notes were drafted with assistance from Claude and edited with
Codex. The author executed the deployment on EC2 and verified the running app.
Codex also checked that all four pages rendered in a browser. The User data
snippet is documented for reproduction; changes to it still require a fresh
deployment test.

AWS references: [EC2 User data](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/user-data.html),
[EC2 private IP addressing](https://docs.aws.amazon.com/AWSEC2/latest/UserGuide/using-instance-addressing.html),
and [Python on Amazon Linux 2023](https://docs.aws.amazon.com/linux/al2023/ug/python.html).

---

## AI use

Team members used AI assistants (Claude, ChatGPT) to help draft and debug code and to edit parts of the documentation and report. Every result in this repository comes from code we ran ourselves on our own AWS resources. We checked AI-assisted work by testing on small samples first, reconciling row counts at every stage (openFDA manifest, bronze, silver, warehouse, MySQL and MongoDB), comparing independent methods (stream vs batch, MapReduce vs Spark), and reviewing every pull request before merging.
