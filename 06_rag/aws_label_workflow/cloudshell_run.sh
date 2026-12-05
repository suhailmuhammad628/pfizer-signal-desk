#!/usr/bin/env bash
set -euo pipefail

if [[ $# -ne 1 ]]; then
  echo 'Usage: bash cloudshell_run.sh YOUR_OWN_EXISTING_BUCKET_NAME' >&2
  exit 2
fi
TASK_BUCKET="$1"
if [[ ! "$TASK_BUCKET" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  echo 'Pass a bucket name only, without s3:// or a prefix.' >&2
  exit 2
fi
TASK_PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
cd "$TASK_PROJECT_DIR"
TASK_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
aws s3api head-bucket --bucket "$TASK_BUCKET" --expected-bucket-owner "$TASK_ACCOUNT_ID"

TASK_RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
TASK_RUN_DIR="$TASK_PROJECT_DIR/runs/$TASK_RUN_ID"
TASK_S3_DEST="s3://$TASK_BUCKET/d/label-rag/runs/$TASK_RUN_ID/"
mkdir -p "$TASK_RUN_DIR/inputs" "$TASK_RUN_DIR/labels" "$TASK_RUN_DIR/chunking" "$TASK_RUN_DIR/logs" "$TASK_RUN_DIR/code"

python3 -m pip install --target "$TASK_PROJECT_DIR/vendor" -r requirements_cloudshell.txt

aws s3 cp s3://isom671-faers-suhail/config/scope_drugs.csv "$TASK_RUN_DIR/inputs/scope_drugs.csv" --only-show-errors
python3 verify_scope.py "$TASK_RUN_DIR/inputs/scope_drugs.csv" drugs.15.json | tee "$TASK_RUN_DIR/logs/scope.log"
python3 fetch_labels.py --manifest drugs.15.json --out-dir "$TASK_RUN_DIR/labels" | tee "$TASK_RUN_DIR/logs/fetch.log"
cp baseline/old_chunks_400.jsonl "$TASK_RUN_DIR/inputs/old_chunks_400.jsonl"
python3 minilm_chunks.py --labels "$TASK_RUN_DIR/labels/labels.jsonl" --output-dir "$TASK_RUN_DIR/chunking" \
  --model-dir model_tokenizer --old-chunks "$TASK_RUN_DIR/inputs/old_chunks_400.jsonl" --targets 128 224 | tee "$TASK_RUN_DIR/logs/chunking.log"

python3 - "$TASK_RUN_DIR" "$TASK_ACCOUNT_ID" "$TASK_S3_DEST" <<'PY'
import json, os, platform, subprocess, sys
from pathlib import Path
output=Path(sys.argv[1])
record={'aws_account':sys.argv[2], 's3_output':sys.argv[3], 'python_version':platform.python_version(),
        'platform':platform.platform(), 'aws_cli':subprocess.check_output(['aws','--version'],text=True).strip(),
        'aws_execution_env':os.environ.get('AWS_EXECUTION_ENV','not_set'),
        'aws_region':os.environ.get('AWS_REGION',os.environ.get('AWS_DEFAULT_REGION','not_set'))}
(output/'aws_runtime.json').write_text(json.dumps(record,indent=2),encoding='utf-8')
PY

cp cloudshell_run.sh fetch_labels.py label_pipeline.py minilm_chunks.py verify_scope.py drugs.15.json requirements_cloudshell.txt "$TASK_RUN_DIR/code/"
cp -R model_tokenizer "$TASK_RUN_DIR/code/"
aws s3 sync "$TASK_RUN_DIR/" "$TASK_S3_DEST" --only-show-errors
echo "Saved AWS run: $TASK_S3_DEST"
aws s3 cp "${TASK_S3_DEST}chunking/run_summary.json" -
