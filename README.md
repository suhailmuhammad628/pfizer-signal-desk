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
S3 bronze: gzip JSON Lines, year=/quarter=        68.0 GiB, 13,836,635 reports
        |
        v   02_spark/silver_flatten.py   (Spark SQL on EMR)
S3 silver_full: Parquet report / report_drug / report_reaction   (1.3 GiB, ~107.6M rows)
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
| `02_spark/` | bronze reconciliation, silver tables, drug scope tagging, Spark SQL tables and benchmark | Muhammad Suhail |
| `03_warehouse/` | *star schema, gold marts, PRR/ROR (to be added)* | Yuewen Wei |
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
| 8 | EMR | `spark-submit tables_benchmark.py` | registers the silver_full tables as `faers.report`, `faers.report_drug`, ... in Spark SQL and times the same query on bronze JSON and silver Parquet (run it again on each new cluster, since the table definitions live in the cluster's metastore) |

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
| Bronze (gzip JSON Lines) | 68.0 GiB | 13,836,635 reports | about 1.5 h for 2024-2025 (3 parallel workers); 2016-2023 over several restarts |
| Silver 2024-2025 (`silver/`) | 280.5 MiB | 2.73M reports, 11.57M drug rows, 8.61M reaction rows | 4.7 min |
| Silver 2016-2025 (`silver_full/`) | 1.30 GiB | 13.84M reports, 53.16M drug rows, 40.64M reaction rows | 15.9 min |
| Drug scope (`silver_full/report_drug_scope`) | 0.01 GiB | 1,318,702 rows | 1.6 min |
| MongoDB extract | 7.6 GB -> 1.7 GB of JSON (1.96 -> 0.16 GiB gzipped) | 139,061 reports | 2.1 min |

### Query speed (Spark SQL tables)

Same question (reports and deaths per year) on the raw JSON and on the silver Parquet, run with `tables_benchmark.py` on one EMR cluster:

| Query | Bronze JSON (68 GiB) | Silver Parquet | Speed-up | Same answer |
|---|---|---|---|---|
| All 10 years | 384.2 s | 2.9 s | 133.5x | yes |
| One quarter (2025 Q4) | 14.6 s | 0.7 s | 19.9x | yes |

For the one-quarter query, the Spark plan shows `PartitionFilters: (year = 2025), (quarter = Q4)` and only the `year=2025/quarter=Q4` folder is read (`logs/benchmark/`).

### Validation

- Every bronze file: reports written = reports listed in the openFDA manifest (0 mismatches).
- `bronze_check.py`: all 40 quarters match the manifest. 13,836,635 in the manifest, 13,836,635 in bronze, 0 quarters differ (`logs/bronze_check/`).
- Silver: Spark read 13,836,635 reports, the same number as bronze. 0 missing receive dates, 0 reports without a drug.
- Each safetyreportid appears once across all 10 years (openFDA publishes only the latest version of a case), so `is_latest_version` is true for every row.
- All 15 study drugs are found, with 3,460 to 153,382 suspect reports each over 2016-2025 (`logs/scope_counts_full/`).

### Challenges

- AWS@Emory did not allow m5.2xlarge, so the cluster uses m5.xlarge with 3 download workers.
- File sizes vary about 70 times (3.5 MB to 227 MB) for the same 12,000 reports, so download times per file varied a lot.
- EMR clusters were shut down about every 3 hours. Because the loader skips files already in S3, each restart continued where it stopped, and the reconciliation shows no reports were lost or duplicated.
- The raw MongoDB extract was 7.6 GB. Removing the openFDA code lists (NDC, SPL, UNII, RxCUI) cut it to 1.7 GB without changing the report content.
- 44% of reports have no patient age.
- Report counts are not rates of harm. Several drugs (Paxlovid, Lagevrio, Rinvoq, Nubeqa, Erleada) launched during the window, so their early quarters have no reports.

---

## Warehouse and signal detection (Yuewen Wei)

*To be added: star schema design, gold marts, PRR / ROR / chi-square method and thresholds, how to run.*

## Operational database and MongoDB (Yuan Chen)

*To be added: MySQL schema, review workflow, MongoDB loading and indexes, Sqoop step, how to run.*

## RAG label checker and app (Zhu Zijing)

*To be added: label sources and chunking, ChromaDB and models, evaluation, Streamlit app, deployment and production URL.*

---

## AI use

*To be agreed by the team and kept consistent with the report's AI-use statement.*
