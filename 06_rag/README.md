# RAG label checker

The CloudShell workflow prepares FDA labels for the 15 study drugs, builds two ChromaDB indexes, and runs the CPU checker against both sets of retrieved passages. It saves run evidence and checker outputs to the project's S3 bucket.

## Reproduce a run in AWS CloudShell

Use Python 3.13 in CloudShell in `us-east-1`. The scripts use the signed-in AWS role. It needs read access to Suhail's scope CSV and Wes's ranked signals CSV, plus read and write access to an existing output bucket in the same account. Model weights and packages are downloaded from their published sources during the run.

Start in the directory containing `06_rag/` and replace `your-project-bucket` with the name of your S3 bucket.

```bash
FAERS_SOURCE_DIR="$PWD/06_rag"
TASK_BUCKET="your-project-bucket"
mkdir -p "$HOME/aws_label_workflow"
cp -R "$FAERS_SOURCE_DIR/aws_label_workflow/." "$HOME/aws_label_workflow/"
cd "$HOME/aws_label_workflow"
bash cloudshell_run.sh "$TASK_BUCKET"
bash retrieval_stage/run.sh "$TASK_BUCKET"
python3 "$FAERS_SOURCE_DIR/checker/run_label_batch.py"
```

Initial model download sizes are about 90 MB for MiniLM and 520 MB for the CPU checker. The CPU checker reuses its temporary cache for the current CloudShell environment. Resume a batch by rerunning its last command for the same retrieval run.

### Outputs

| Stage | CloudShell files | S3 prefix |
| --- | --- | --- |
| Preparation | `runs/<run-id>/` | `d/label-rag/runs/<run-id>/` |
| Retrieval | `retrieval_runs/<run-id>/` | `d/label-rag/retrieval/<run-id>/` |
| Checker | `retrieval_runs/<run-id>/checker_batch/qwen-cited-choice-v1/` | `d/label-rag/label-checker/<run-id>/batch/qwen-cited-choice-v1/` |

The verified team snapshot covers the top two 2025 Q4 ranked signals for each of 14 drugs with qualifying signals. It contains 28 questions and 56 checker outputs across the 128- and 224-token configurations. Use the existing AWS retrieval run to reproduce the evaluation for those exact questions. `07_app/` loads the resulting answers and their source labels.

## Evaluate an existing run

Read `aws_label_workflow/retrieval_stage/EVALUATION_GUIDE.md` for the reference and rating protocol. Finalize the reference CSV from the matching source labels and preserve the reviewers' independent initial ratings. Use the adjudicated reference CSV for retrieval scoring.

```bash
cd "$HOME/aws_label_workflow"
python3 retrieval_stage/score_retrieval.py \
  --run retrieval_runs/YOUR_RUN_ID \
  --references path/to/reference_questions_reviewed.csv
```

The scorer reports evidence-span Hit@1, Hit@3, and MRR@3 for reviewed labeled questions. Use separate human ratings for checker decisions, citation quality, and reviewer agreement. Keep the model, query set, and output snapshot fixed for that comparison.
