#!/usr/bin/env bash
# Purpose: Extract MySQL review decisions with Sqoop and upload them to S3.
# Run interactively on the EMR primary node with the JDBC driver installed.
# Development: keep the reverse SSH tunnel to Windows MySQL open.
# Production: set MYSQL_HOST, MYSQL_PORT, MYSQL_USER and S3_DEST as needed.
set -euo pipefail

MYSQL_HOST=${MYSQL_HOST:-127.0.0.1}
MYSQL_PORT=${MYSQL_PORT:-13306}
MYSQL_DATABASE=${MYSQL_DATABASE:-pfizer_safety}
MYSQL_USER=${MYSQL_USER:-pfizer_loader}
S3_DEST=${S3_DEST:-s3://aws-logs-994185520578-us-east-1/pfizer/review_decisions/review_decisions.tsv}

# Use a fresh directory on every run; do not delete previous results.
RUN_DIR=$(mktemp -d "$HOME/sqoop_review_XXXXXX")
OUT="$RUN_DIR/output"

# Do not pipe or redirect this command: -P needs an interactive terminal.
sqoop import \
  -D mapreduce.framework.name=local \
  -D fs.defaultFS=file:/// \
  --connect "jdbc:mysql://${MYSQL_HOST}:${MYSQL_PORT}/${MYSQL_DATABASE}" \
  --driver com.mysql.cj.jdbc.Driver \
  --username "$MYSQL_USER" \
  --table review_decision \
  --columns decision_id,case_id,reviewer_id,decision,comments,decision_at \
  --target-dir "$OUT" \
  --num-mappers 1 \
  --as-textfile \
  --fields-terminated-by '\t' \
  -P

test -f "$OUT/_SUCCESS"
test -f "$OUT/part-m-00000"
printf 'Output directory: %s\n' "$OUT"
printf 'Exported physical lines: '
wc -l < "$OUT/part-m-00000"
# TSV format for the demonstrated dataset; reject malformed multiline/tab fields.
awk -F '\t' 'NF != 6 {bad=1} END {exit bad}' "$OUT/part-m-00000" || {
  echo 'Unexpected TSV field count; upload cancelled.' >&2
  exit 1
}
printf 'Uploading to %s\n' "$S3_DEST"
aws s3 cp "$OUT/part-m-00000" "$S3_DEST"
aws s3 ls "$S3_DEST"
echo 'Sqoop write-back complete.'
