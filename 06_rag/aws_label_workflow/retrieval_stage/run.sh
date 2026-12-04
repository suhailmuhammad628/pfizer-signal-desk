#!/usr/bin/env bash
set -euo pipefail
if [[ $# -ne 1 ]]; then
  echo 'Usage: bash retrieval_stage/run.sh YOUR_OWN_BUCKET_NAME' >&2
  exit 2
fi
TASK_BUCKET="$1"
if [[ ! "$TASK_BUCKET" =~ ^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$ ]]; then
  echo 'Pass only the bucket name.' >&2
  exit 2
fi
TASK_STAGE_DIR="$(cd "$(dirname "$0")" && pwd)"
TASK_PROJECT_DIR="$(cd "$TASK_STAGE_DIR/.." && pwd)"
TASK_ACCOUNT_ID="$(aws sts get-caller-identity --query Account --output text)"
aws s3api head-bucket --bucket "$TASK_BUCKET" --expected-bucket-owner "$TASK_ACCOUNT_ID"
TASK_RUN_ID="$(date -u +%Y%m%dT%H%M%SZ)-$(python3 -c 'import uuid; print(uuid.uuid4().hex[:8])')"
TASK_OUTPUT="$TASK_PROJECT_DIR/retrieval_runs/$TASK_RUN_ID"
TASK_S3_DEST="s3://$TASK_BUCKET/d/label-rag/retrieval/$TASK_RUN_ID/"
mkdir -p "$TASK_OUTPUT/inputs/top_signals" "$TASK_OUTPUT/logs" "$TASK_OUTPUT/code"

python3 -m pip install --no-cache-dir --target "$TASK_STAGE_DIR/vendor" -r "$TASK_STAGE_DIR/requirements.txt"
aws s3 cp s3://isom671-faers-gold-wes/gold/top_signals_csv/ "$TASK_OUTPUT/inputs/top_signals/" \
  --recursive --exclude '*' --include '*.csv' --only-show-errors
python3 "$TASK_STAGE_DIR/retrieval.py" --project "$TASK_PROJECT_DIR" \
  --signals-dir "$TASK_OUTPUT/inputs/top_signals" --out-dir "$TASK_OUTPUT" \
  --model-cache "$TASK_PROJECT_DIR/model_cache" --expected-account "$TASK_ACCOUNT_ID" \
  --queries-per-drug 2 | tee "$TASK_OUTPUT/logs/retrieval.log"

python3 - "$TASK_OUTPUT" "$TASK_ACCOUNT_ID" "$TASK_S3_DEST" "$TASK_STAGE_DIR" <<'PY'
from pathlib import Path
import importlib.metadata, json, os, platform, subprocess, sys
sys.path.insert(0,str(Path(sys.argv[4])/'vendor'))
record={'aws_account':sys.argv[2], 's3_output':sys.argv[3], 'python_version':platform.python_version(),
        'platform':platform.platform(), 'aws_cli':subprocess.check_output(['aws','--version'],text=True).strip(),
        'aws_execution_env':os.environ.get('AWS_EXECUTION_ENV','not_set'),
        'versions':{name:importlib.metadata.version(name) for name in ['tokenizers','onnxruntime','chromadb','numpy']}}
(Path(sys.argv[1])/'aws_runtime.json').write_text(json.dumps(record,indent=2),encoding='utf-8')
PY

cp "$TASK_STAGE_DIR/"*.py "$TASK_STAGE_DIR/"*.json "$TASK_STAGE_DIR/"*.md "$TASK_STAGE_DIR/requirements.txt" "$TASK_STAGE_DIR/run.sh" "$TASK_OUTPUT/code/"
tar -czf "$TASK_OUTPUT/chroma_backup.tar.gz" -C "$TASK_OUTPUT" chroma
aws s3 sync "$TASK_OUTPUT/" "$TASK_S3_DEST" --exclude 'chroma/*' --only-show-errors
echo "Saved AWS retrieval run: $TASK_S3_DEST"
aws s3 cp "${TASK_S3_DEST}retrieval_summary.json" -
