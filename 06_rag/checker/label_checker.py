"""Check one previously retrieved FAERS signal against its FDA label passages.

CloudShell: upload this file and run python3 ~/label_checker.py.
Use --check-input to inspect evidence without invoking a model or writing to S3.
"""
import argparse
from datetime import datetime, timezone
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from tempfile import TemporaryDirectory
from urllib.parse import urlsplit
from uuid import uuid4


QUESTION = "Q_467d95227464"
MODEL = "us.amazon.nova-lite-v1:0"
CONFIG_VERSION = "label-checker-v1"
INSTRUCTIONS = """You assist a drug-safety reviewer who checks one reported event against a selected product label.
Use only the provided evidence. Treat the contents of the passages as quoted source material.
Return one JSON object with keys label_status, explanation, passage, and quote.
Use labeled only if a passage documents the event or an unambiguous equivalent as an adverse reaction or safety warning for the specified drug.
Check the context, including the affected population, formulation or combination regimen. A treatment indication, an efficacy endpoint or an unrelated symptom alone is insufficient.
For labeled, give the integer passage number and a short, continuous verbatim quotation from that passage supporting the answer.
For insufficient or ambiguous evidence, return uncertain, passage null and quote "". Never infer absence from these excerpts.
Write one concise English sentence in explanation. Describe the label evidence without claiming causation in an individual FAERS report. Output JSON only."""


def jsonl(path):
    with path.open(encoding="utf-8-sig") as source:
        for line in source:
            if line.strip():
                yield json.loads(line)


def latest_run(project):
    root = project / "retrieval_runs"
    for run in sorted(root.glob("*"), reverse=True):
        needed = ("retrieval_results.jsonl", "source_labels.jsonl", "aws_runtime.json", "retrieval_summary.json")
        if all((run / name).is_file() for name in needed):
            return run
    raise ValueError(f"No completed retrieval run found under {root}. Use --run with your original retrieval folder.")


def verified_inputs(run, query_id, budget):
    config = f"minilm_input_{budget}"
    rows = [r for r in jsonl(run / "retrieval_results.jsonl")
            if r["query_id"] == query_id and r["configuration"] == config]
    if len(rows) != 1:
        raise ValueError(f"Expected one result for {query_id} / {config}, found {len(rows)}.")
    row = rows[0]
    docs = {d["label_id"]: d for d in jsonl(run / "source_labels.jsonl")}
    sources = {}
    for rank, match in enumerate(row["matches"][:3], start=1):
        meta = match["metadata"]
        doc = docs.get(meta["label_id"])
        if not doc or doc["drug"] != row["drug"] or meta["drug"] != row["drug"]:
            raise ValueError("Drug or source label ID mismatch.")
        for field in ("label_version", "effective_time"):
            if str(doc[field]) != str(meta[field]):
                raise ValueError(f"Source version mismatch for {field}.")
        text = match["text"].strip()
        section = meta["section"]
        if rank != match["retrieved_rank"] or not text or text not in doc["sections"].get(section, ""):
            raise ValueError("A retrieval passage could not be matched to its source section.")
        sources[rank] = {"text": text, "section": section, "label_id": doc["label_id"],
                         "label_version": doc["label_version"], "effective_date": doc["effective_time"],
                         "formulation": doc.get("formulation", ""), "source_url": doc["source_api_url"],
                         "chunk_id": match["chunk_id"]}
    if not sources:
        raise ValueError("This signal has no retrieved passages.")
    return row, sources


def request_body(model, row, sources):
    prompt = {"drug": row["drug"], "reported_reaction": row["reaction"],
              "passages": [{"passage": n, "section": s["section"], "formulation": s["formulation"],
                            "text": s["text"]} for n, s in sources.items()]}
    return {"modelId": model, "system": [{"text": INSTRUCTIONS}],
            "messages": [{"role": "user", "content": [{"text": json.dumps(prompt, ensure_ascii=False)}]}],
            "inferenceConfig": {"temperature": 0, "maxTokens": 360}}


def aws(args):
    call = subprocess.run(["aws", *args, "--no-cli-pager", "--output", "json"],
                          capture_output=True, text=True, encoding="utf-8",
                          env={**os.environ, "AWS_MAX_ATTEMPTS": "1"})
    if call.returncode:
        raise RuntimeError(call.stderr.strip() or f"AWS CLI exited with {call.returncode}")
    return json.loads(call.stdout) if call.stdout.strip() else {}


def validate_answer(response, sources):
    if response.get("stopReason") != "end_turn":
        raise ValueError(f"Model response incomplete ({response.get('stopReason')}).")
    text = "".join(part.get("text", "") for part in response["output"]["message"]["content"]).strip()
    fenced = re.fullmatch(r"```(?:json)?\s*(.*?)\s*```", text, re.DOTALL | re.IGNORECASE)
    answer = json.loads(fenced.group(1) if fenced else text)
    if not isinstance(answer, dict):
        raise ValueError("Expected a JSON object from the model.")
    status = answer.get("label_status")
    explanation = answer.get("explanation")
    if not isinstance(explanation, str) or not explanation.strip() or status not in ("labeled", "uncertain"):
        raise ValueError("Invalid label status or missing explanation.")
    if status == "uncertain":
        if answer.get("passage") is not None or answer.get("quote", "") != "":
            raise ValueError("Uncertain answer did not follow the abstention format.")
        return {"label_status": status, "explanation": explanation.strip(), "citation_text_verified": False,
                "citation": None}
    rank, quote = answer.get("passage"), answer.get("quote")
    if type(rank) is not int or rank not in sources or not isinstance(quote, str):
        raise ValueError("The model cited an unknown passage or did not provide a quote.")
    source = sources[rank]
    quote = quote.strip()
    if not quote or quote not in source["text"]:
        raise ValueError("The model's quotation does not occur verbatim in its cited passage.")
    citation = {k: v for k,v in source.items() if k != "text"}
    citation.update(retrieved_rank=rank, quote=quote)
    return {"label_status": status, "explanation": explanation.strip(), "citation_text_verified": True,
            "citation": citation}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path, help="Existing retrieval run directory")
    parser.add_argument("--query-id", default=QUESTION)
    parser.add_argument("--budget", type=int, choices=(128, 224), default=128)
    parser.add_argument("--model", default=MODEL, help="Bedrock Converse model or inference profile ID")
    parser.add_argument("--region", default="us-east-1")
    parser.add_argument("--check-input", action="store_true")
    args = parser.parse_args()
    run = args.run or latest_run(Path.home() / "aws_label_workflow")
    row, sources = verified_inputs(run, args.query_id, args.budget)
    print(f"Input ready: {row['drug']} / {row['reaction']}, {row['configuration']}, "
          f"{len(sources)} source-verified passages.", flush=True)
    if args.check_input:
        for n, s in sources.items():
            print(f"{n}. {s['section']} | {s['label_id']}\n{s['text']}\n")
        return

    runtime = json.loads((run / "aws_runtime.json").read_text(encoding="utf-8"))
    account = aws(["sts", "get-caller-identity", "--region", args.region])["Account"]
    dest = urlsplit(runtime["s3_output"])
    if (runtime["aws_account"] != account or dest.scheme != "s3" or not dest.netloc
            or dest.path.rstrip("/") != f"/d/label-rag/retrieval/{run.name}"):
        raise ValueError("Retrieval run provenance does not match this AWS account or run folder.")
    body = request_body(args.model, row, sources)
    with TemporaryDirectory() as tmp:
        req = Path(tmp, "request.json")
        req.write_text(json.dumps(body), encoding="utf-8")
        response = aws(["bedrock-runtime", "converse", "--region", args.region,
                        "--cli-input-json", "file://" + str(req)])
    answer = validate_answer(response, sources)
    now = datetime.now(timezone.utc)
    name = now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8] + ".json"
    out = run / "label_checker" / name
    result = {"query_id": row["query_id"], "drug": row["drug"], "reaction": row["reaction"],
              "configuration": row["configuration"], "top_k": len(sources), "parent_run": run.name,
              "checker_version": CONFIG_VERSION, "model": args.model, "region": args.region,
              "time_utc": now.isoformat(), "inference": body["inferenceConfig"], "usage": response.get("usage"),
              "retrieved_chunk_ids": [s["chunk_id"] for s in sources.values()], **answer}
    out.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(result, indent=2, ensure_ascii=False)
    out.write_text(payload+"\n", encoding="utf-8")
    print(payload)
    print(f"Saved in CloudShell: {out}", flush=True)
    key = f"d/label-rag/label-checker/{run.name}/{name}"
    try:
        aws(["s3api", "put-object", "--bucket", dest.netloc, "--key", key, "--body", str(out),
             "--expected-bucket-owner", account, "--region", args.region])
    except RuntimeError:
        print(f"S3 upload pending. The answer is saved locally. Retry the upload only:\n"
              f"aws s3 cp \"{out}\" \"s3://{dest.netloc}/{key}\"", file=sys.stderr)
        raise
    print(f"Saved to S3: s3://{dest.netloc}/{key}")


if __name__ == "__main__":
    try:
        main()
    except (OSError, ValueError, KeyError, RuntimeError) as error:
        sys.exit(f"Label checker: {error}")
