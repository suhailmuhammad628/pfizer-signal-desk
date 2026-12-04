"""Run the two existing CPU checker configurations on the same retrieval questions.

In CloudShell, upload next to label_checker.py and label_checker_cpu.py.
Run python3 ~/run_label_batch.py from any directory.
"""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import sys
import tempfile
from urllib.parse import urlsplit
from uuid import uuid4

from label_checker import aws, jsonl, latest_run, verified_inputs
import label_checker_cpu as cpu


def save(path, text):
    temp = path.with_name(f".{path.name}.{uuid4().hex}.tmp")
    try:
        temp.write_text(text, encoding="utf-8")
        temp.replace(path)
    finally:
        temp.unlink(missing_ok=True)


def compatible(result, run, question, config, sources):
    expected = {"parent_run":run.name, "checker_version":cpu.VERSION, "model":cpu.REPO,
                "model_revision":cpu.REV, "configuration":config, "query_id":question["query_id"],
                "drug":question["drug"], "reaction":question["reaction"],
                "retrieved_chunk_ids":[s["chunk_id"] for s in sources.values()]}
    if any(result.get(k) != v for k, v in expected.items()):
        return False
    if result.get("label_status") == "uncertain":
        return result.get("citation") is None and result.get("citation_text_verified") is False
    cite = result.get("citation") or {}
    source = sources.get(cite.get("retrieved_rank"))
    return bool(result.get("label_status") == "labeled" and result.get("citation_text_verified") is True
                and source and cite.get("quote") and cite["quote"] in source["text"]
                and all(cite.get(k) == source[k] for k in ("chunk_id", "label_id", "label_version", "section")))


def main():
    project = Path.home() / "aws_label_workflow"
    vendor = project / "retrieval_stage" / "vendor"
    if vendor.is_dir():
        sys.path.insert(0, str(vendor))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, help="Specific retrieval run. Default: latest completed run.")
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) /
                        f"faers-qwen-{getattr(os, 'getuid', lambda: 'user')()}-{cpu.REV[:10]}")
    parser.add_argument("--local-only", action="store_true", help="For local tests; skip AWS.")
    args = parser.parse_args()
    run = args.run or latest_run(project)
    questions = list(jsonl(run / "questions.jsonl"))
    if not questions or len({q["query_id"] for q in questions}) != len(questions):
        raise ValueError("The input must contain distinct questions.")
    if not args.local_only:
        runtime = json.loads((run / "aws_runtime.json").read_text(encoding="utf-8"))
        account = aws(["sts","get-caller-identity","--region","us-east-1"])["Account"]
        dest = urlsplit(runtime["s3_output"])
        if (account != runtime["aws_account"] or dest.scheme != "s3" or not dest.netloc
                or dest.path.rstrip("/") != f"/d/label-rag/retrieval/{run.name}"):
            raise ValueError("The retrieval run and current AWS account do not match.")

    out = run / "checker_batch" / cpu.VERSION
    out.mkdir(parents=True, exist_ok=True)
    checkpoint = out / "answers.jsonl"
    known = {}
    single = run / "label_checker_cpu"
    for path in sorted(single.glob("*.json")):
        item = json.loads(path.read_text(encoding="utf-8"))
        known[item["query_id"], item["configuration"]] = item
    if checkpoint.is_file():
        for item in jsonl(checkpoint):
            known[item["query_id"], item["configuration"]] = item

    done = {}
    weights_ready = False
    total = len(questions) * 2
    # Checkpoint each result separately so an interrupted retry also keeps later saved rows.
    # Verify the original questions, source versions, retrieved chunks and copied citations on reuse.
    case_dir = out / "cases"
    case_dir.mkdir(exist_ok=True)
    print(f"Using {run.name}: {len(questions)} questions x 2 configurations.", flush=True)
    for question in questions:
        for budget in (128, 224):
            qid = question["query_id"]
            if not qid.startswith("Q_") or not qid[2:].isascii() or not qid[2:].isalnum():
                raise ValueError("Invalid query ID")
            config = f"minilm_input_{budget}"
            row, sources = verified_inputs(run, qid, budget)
            if (row["drug"], row["reaction"]) != (question["drug"], question["reaction"]):
                raise ValueError(f"Question and retrieval input differ for {qid}.")
            case = case_dir / f"{qid}_{budget}.json"
            result = (json.loads(case.read_text(encoding="utf-8")) if case.exists()
                      else known.get((qid, config), {}))
            reused = compatible(result, run, question, config, sources)
            if not reused:
                if not weights_ready:
                    cpu.ensure_weights(args.cache)
                    weights_ready = True
                result = {"query_id":qid, "drug":row["drug"], "reaction":row["reaction"],
                          "configuration":config,"parent_run":run.name,"checker_version":cpu.VERSION,
                          "model":cpu.REPO,"model_revision":cpu.REV,"engine":"ONNX Runtime CPU",
                          "time_utc":datetime.now(timezone.utc).isoformat(),
                          "retrieved_top_k":len(sources),
                          "retrieved_chunk_ids":[s["chunk_id"] for s in sources.values()],
                          **cpu.check(args.cache, row, sources)}
                if not compatible(result, run, question, config, sources):
                    raise ValueError("Checker result failed source validation for " + qid)
            result.update(year=question["year"], quarter=question["quarter"], signal_rank=question["rank"])
            save(case, json.dumps(result, ensure_ascii=False) + "\n")
            done[qid, config] = result
            action = "reused" if reused else "checked"
            print(f"[{len(done)}/{total}] {action} {config} {row['drug']} / {row['reaction']} -> {result['label_status']}", flush=True)
    save(checkpoint, "".join(json.dumps(item,ensure_ascii=False)+"\n" for item in done.values()))
    counts = {}
    for budget in (128,224):
        config = f"minilm_input_{budget}"
        counts[config] = dict(Counter(r["label_status"] for r in done.values() if r["configuration"] == config))
    summary = {"parent_run":run.name,"questions":len(questions),"answers":len(done),"by_configuration":counts,
               "human_scoring":"pending","checker_version":cpu.VERSION,"model_revision":cpu.REV}
    summary_path = out / "batch_summary.json"
    save(summary_path, json.dumps(summary, indent=2) + "\n")
    print(f"Batch complete: {len(done)} answers for {len(questions)} questions.", flush=True)
    print(f"Local files: {out}", flush=True)
    if not args.local_only:
        prefix = f"d/label-rag/label-checker/{run.name}/batch/{cpu.VERSION}/"
        for path in (checkpoint, summary_path):
            aws(["s3api","put-object","--bucket",dest.netloc,"--key",prefix + path.name,
                 "--body",str(path),"--expected-bucket-owner",account,"--region","us-east-1"])
        print(f"Saved batch to S3: s3://{dest.netloc}/{prefix}", flush=True)


if __name__ == "__main__":
    try:
        main()
    except (ImportError, OSError, ValueError, KeyError, RuntimeError) as exc:
        sys.exit(f"Batch checker: {exc}")
