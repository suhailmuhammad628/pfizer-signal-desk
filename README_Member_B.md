## Part B — Operational databases (MySQL, MongoDB and Sqoop)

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

Output: `s3://aws-logs-994185520578-us-east-1/pfizer/review_decisions/review_decisions.tsv` (Part C's cross-account read access still needs confirmation).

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
