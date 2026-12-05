# Section 3 — Operational Databases and Data Integration

## 3.1 MySQL relational database and ER model

We used MySQL for the operational part of Pfizer Signal Desk because the review process needs structured relationships and consistent updates. We separated the drug master, safety signals, FDA label references and reviewer workflow into 11 operational tables, following a 3NF-oriented design [ER model; schema validation]. Manufacturers and drug classes are stored separately from products. The `product_ingredient` bridge connects products to their active ingredients, including combination products such as Paxlovid. Primary keys and foreign keys connect the tables so that a review decision can be traced back to its reviewer, case, signal and product. The initial seed data contains 15 products, 9 manufacturers, 5 drug classes, 16 active ingredients, 16 product-ingredient relationships and 6 synthetic reviewers [MySQL seed count query].

We used Spark JDBC to load the gold marts from S3 into MySQL. The three dashboard tables keep the original gold column names for application integration, while the prioritized drug–reaction–quarter records are mapped to product IDs in the operational `signal` table. The loader validates staging row counts before publishing the marts and updates existing signals without replacing their IDs or review records. This keeps the analytical refresh separate from the reviewer workflow.

| Target | Source rows | Loaded rows |
|---|---:|---:|
| `mart_competitor` | 201,965 | 201,965 |
| `mart_current_signals` | 11,044 | 11,044 |
| `mart_kpi_quarter` | 516 | 516 |
| `signal` (prioritized subset) | 139 | 139 |
| Total | 213,664 | 213,664 |

Source: [load_marts_fast.log]. The marts were generated from the 2016–2025 gold warehouse [Part C gold update]. The operational signals loaded in this run are from 2025 Q4 [load_marts_fast.log].

During testing, individual JDBC inserts through the SSH tunnel were slow. The first retry was still incomplete after approximately 14 minutes [JDBC monitoring screenshot]. We enabled `rewriteBatchedStatements=true` in the Connector/J URL, which allows batches of inserts to be sent more efficiently. The optimized job completed in 78.10 seconds and all source-to-staging counts matched [load_marts_fast.log]. After loading the marts, the database contained 14 tables [Sqoop list-tables].

We also created 20 review cases from flagged signals using a demonstration priority rule based on PRR [review-case query]. To test the workflow, we assigned one case to a synthetic reviewer, changed its status from Open to In Review, recorded the status change and submitted a Further Investigation decision [review-workflow query; Sqoop output]. This verifies the relational workflow in the development database, rather than a clinical decision about the drug.

## 3.2 MongoDB document database

We used MongoDB for the case-level FAERS documents because a report can contain multiple drugs and reactions. Preserving the original nested JSON makes it possible to retrieve the full report without joining several relational tables. The development database contains the `faers_reports`, `drug_labels` and `rag_audit_log` collections [MongoDB collection listing]. We integrated 17 FDA label documents covering all 15 products and 56 RAG audit records from Part D. MySQL also contains 17 matching label records. All 28 RAG questions matched operational signals. Both configurations agreed on 26 classifications: 12 labeled and 14 uncertain. Two disagreements were retained in MongoDB without updating MySQL, leaving 113 pending signals. Configuration agreement was 92.9%, which does not represent clinical accuracy. Human evaluation remains pending.

The Python loader streams compressed JSON Lines from S3 and writes documents in batches of 250 using upserts keyed by `safetyreportid` [load_mongo.py]. We imported 139,061 reports from 8 files in 322.43 seconds. The total source records, distinct report IDs and MongoDB document count were identical, with no duplicate source IDs in this extract [mongo_import.log]. This import uses the original 2024–2025 scoped dataset, not the full ten-year warehouse [Part A staging update; mongo_import.log].

| Storage metric | Measured result |
|---|---:|
| Logical BSON document size | 9,249,728,418 bytes (8.61 GiB) |
| Allocated collection storage | 4,384,083,968 bytes (4.08 GiB) |
| Index storage | 16,011,264 bytes (15.27 MiB) |

Source: [mongo_queries.log, collection storage metrics]. Allocated collection storage is approximately 52.6% smaller than logical document size, excluding index storage [mongo_queries.log, calculated].

We created four lookup indexes in addition to the default `_id` index and ran six aggregation queries covering report seriousness, quarterly report counts, reporting countries, common reaction terms, suspect drug names and an Eliquis/apixaban drill-down [mongo_queries.js; mongo_queries.log]. The drill-down checks that the suspect role and drug name match within the same nested drug record. It also counts each reaction term only once per report. The example returned 3,070 reports containing Death, 686 containing Haemorrhage and 664 containing Gastrointestinal haemorrhage [MongoDB Q6]. These are reported terms, not confirmed drug-caused outcomes or incidence rates.

## 3.3 Sqoop feedback loop

To connect the operational review process back to the analytical warehouse, we used Apache Sqoop on an EMR 6.15.0 cluster [EMR configuration; Sqoop version]. Since the development MySQL database was running locally, we connected through a reverse SSH tunnel and ran Sqoop in local MapReduce mode with one mapper [Sqoop import command]. We used `sqoop import` to extract `review_decision` into a tab-separated file, then uploaded the result to S3. The successful job retrieved one synthetic review decision, produced a `_SUCCESS` marker and the uploaded object was 100 bytes [Sqoop output; S3 listing].

S3 destination: `s3://aws-logs-994185520578-us-east-1/pfizer/review_decisions/review_decisions.tsv`.

The file contains decision ID, case ID, reviewer ID, decision, comments and decision timestamp without a header. This completes the tested development feedback loop from MySQL to S3. Part C confirmed cross-account read access to the exported file. The warehouse review fact table remains a documented design rather than an implemented table. Production deployment is a separate step and has not yet been verified.

---

# Section 7 — Limitations (Member B contribution)

- The document database uses the 2024–2025 scoped FAERS extract, while the gold warehouse covers 2016–2025 [Part A staging update; Part C gold update]. Historical dashboard signals may therefore have no corresponding MongoDB case-level documents. Name-based drug matching in the MongoDB drill-down may also differ from the warehouse's harmonized mappings.
- Manufacturer assignments are simplified to one company per product, and PRR-based case priority is a demonstration rule, not a clinically validated risk assessment. FDA label and RAG persistence were verified in development, but human evaluation and production deployment remain pending. The Sqoop loop was demonstrated using one synthetic decision [Sqoop output], not a live production workload.

# Section 8 — AI use (Member B contribution)

I used ChatGPT to help draft SQL, Python and MongoDB queries and troubleshoot the environment. I checked the results by running the scripts, validating row counts, inspecting database joins and confirming the Sqoop output in S3.
