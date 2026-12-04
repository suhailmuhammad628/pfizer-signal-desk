"""Build MiniLM/Chroma indexes and retrieve evidence on the user's AWS run.

Reference annotations and final label-status decisions are not inferred from signals.
"""
from __future__ import annotations

import argparse
from collections import Counter, defaultdict
import csv
from datetime import datetime, timezone
import hashlib
import html
import json
import math
from pathlib import Path
import platform
import sys
import time

HERE = Path(__file__).resolve().parent
if (HERE / "vendor").is_dir():
    sys.path.insert(0, str(HERE / "vendor"))


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def write_jsonl(path, rows):
    with Path(path).open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def write_csv(path, rows):
    if not rows:
        return
    with Path(path).open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(rows[0]))
        writer.writeheader()
        writer.writerows(rows)


def integer(value):
    number = float(value)
    if not math.isfinite(number) or int(number) != number:
        raise ValueError("Expected a finite integer: " + str(value))
    return int(number)


def read_signals(directory, lookup_path):
    with Path(lookup_path).open(encoding="utf-8-sig", newline="") as handle:
        lookup = list(csv.DictReader(handle))
    aliases = {}
    for row in lookup:
        for alias in (row["drug"], row["ingredient"], row["match_term"], row["brand"]):
            key = alias.strip().upper()
            if key in aliases and aliases[key] != row["drug"]:
                raise ValueError("Ambiguous scope alias: " + key)
            aliases[key] = row["drug"]
    files = sorted(Path(directory).glob("*.csv"))
    if not files:
        raise ValueError("No ranked CSV found in " + str(directory))
    required = {"drug", "reaction", "year", "quarter", "a", "prr", "ror", "ror_lower", "rank"}
    records, seen, duplicates = [], {}, 0
    for path in files:
        with path.open(encoding="utf-8-sig", newline="") as handle:
            reader = csv.DictReader(handle)
            if not required.issubset(reader.fieldnames or []):
                raise ValueError("Missing ranked-signals columns in " + str(path))
            for row in reader:
                incoming = row["drug"].strip().upper()
                if incoming not in aliases:
                    raise ValueError("Signal drug is outside the canonical lookup: " + incoming)
                record = {"drug": aliases[incoming], "source_drug": incoming,
                          "reaction": row["reaction"].strip(), "year": integer(row["year"]),
                          "quarter": row["quarter"].strip().upper(), "a": integer(row["a"]),
                          "rank": integer(row["rank"])}
                if record["quarter"] not in ("Q1", "Q2", "Q3", "Q4") or record["a"] < 0 or record["rank"] < 1:
                    raise ValueError("Invalid signal period/count/rank.")
                for name in ("prr", "ror", "ror_lower"):
                    record[name] = float(row[name])
                    if not math.isfinite(record[name]) or record[name] < 0:
                        raise ValueError("Invalid signal metric: " + name)
                key = (record["drug"], record["reaction"], record["year"], record["quarter"])
                if key in seen:
                    if seen[key] != record:
                        raise ValueError("Conflicting signal versions; keep one current CSV snapshot.")
                    duplicates += 1
                    continue
                seen[key] = record
                records.append(record)
    if not records:
        raise ValueError("Ranked CSV contains no signal rows.")
    latest = max((row["year"], row["quarter"]) for row in records)
    current = [row for row in records if (row["year"], row["quarter"]) == latest]
    groups = defaultdict(list)
    for row in current:
        groups[row["drug"]].append(row)
    rank_mismatches = 0
    for drug, values in groups.items():
        if len({row["rank"] for row in values}) != len(values):
            raise ValueError("Repeated per-drug ranks in the latest period: " + drug)
        ordered = sorted(values, key=lambda row: row["rank"])
        rank_mismatches += sum((right["a"], right["ror_lower"]) > (left["a"], left["ror_lower"])
                               for left, right in zip(ordered, ordered[1:]))
    report = {"files": [str(path) for path in files],
              "file_sha256": {path.name: hashlib.sha256(path.read_bytes()).hexdigest() for path in files},
              "rows": len(records), "identical_duplicates_skipped": duplicates,
              "selected_period": {"year": latest[0], "quarter": latest[1]}, "latest_period_rows": len(current),
              "latest_period_drugs": sorted(groups), "latest_period_drug_count": len(groups),
              "scope_drugs_without_latest_signals": sorted({row["drug"] for row in lookup} - set(groups)),
              "report_count_then_ror_lower_order_mismatches": rank_mismatches,
              "rank_interpretation": "per drug; use the supplied rank"}
    return current, report


def make_questions(signals, per_drug):
    groups = defaultdict(list)
    for row in signals:
        groups[row["drug"]].append(row)
    questions = []
    for drug in sorted(groups):
        for row in sorted(groups[drug], key=lambda x: x["rank"])[:per_drug]:
            identity = json.dumps([drug, row["reaction"], row["year"], row["quarter"]])
            questions.append({"query_id": "Q_" + hashlib.sha256(identity.encode()).hexdigest()[:12], **row,
                              "query": f"Find safety-label evidence about {row['reaction']} for {drug}."})
    return questions


class MiniLM:
    def __init__(self, graph_path, tokenizer_path):
        import numpy as np
        import onnxruntime as ort
        from tokenizers import Tokenizer
        self.np = np
        self.tokenizer = Tokenizer.from_file(str(tokenizer_path))
        self.tokenizer.no_truncation()
        self.tokenizer.enable_padding(pad_id=0, pad_token="[PAD]", pad_type_id=0)
        options = ort.SessionOptions()
        options.intra_op_num_threads = 1
        options.inter_op_num_threads = 1
        self.session = ort.InferenceSession(str(graph_path), sess_options=options, providers=["CPUExecutionProvider"])
        self.input_names = {value.name for value in self.session.get_inputs()}
        self.max_observed_tokens = 0

    def encode(self, texts, batch_size=8):
        np = self.np
        vectors = []
        for start in range(0, len(texts), batch_size):
            encoded = self.tokenizer.encode_batch(texts[start:start + batch_size], add_special_tokens=True)
            actual = max(sum(value.attention_mask) for value in encoded)
            self.max_observed_tokens = max(self.max_observed_tokens, actual)
            if actual > 256:
                raise ValueError("Embedding input exceeds the 256-token limit; no truncation is allowed.")
            inputs = {"input_ids": np.asarray([value.ids for value in encoded], dtype=np.int64),
                      "attention_mask": np.asarray([value.attention_mask for value in encoded], dtype=np.int64),
                      "token_type_ids": np.asarray([value.type_ids for value in encoded], dtype=np.int64)}
            result = self.session.run(None, {name: inputs[name] for name in self.input_names})
            tokens = next((array for array in result if array.ndim == 3 and array.shape[-1] == 384), None)
            if tokens is not None:
                mask = inputs["attention_mask"].astype(np.float32)[..., None]
                pooled = (tokens * mask).sum(axis=1) / np.maximum(mask.sum(axis=1), 1e-9)
            else:
                pooled = next((array for array in result if array.ndim == 2 and array.shape[-1] == 384), None)
                if pooled is None:
                    raise ValueError("Unexpected official MiniLM ONNX output shape.")
            pooled = pooled / np.maximum(np.linalg.norm(pooled, axis=1, keepdims=True), 1e-12)
            if not np.isfinite(pooled).all():
                raise ValueError("Non-finite embeddings.")
            vectors.append(pooled.astype(np.float32))
        return np.concatenate(vectors, axis=0)


def write_review_html(path, results):
    esc = lambda value: html.escape(str(value))
    parts = ["<!doctype html><html lang='en'><meta charset='utf-8'><title>Retrieved label evidence</title>",
             "<style>body{font:16px/1.6 system-ui;max-width:1100px;margin:32px auto;padding:0 20px;color:#183047}",
             "article{border:1px solid #ccd6df;border-radius:8px;padding:20px;margin:20px 0}pre{white-space:pre-wrap;font:15px/1.6 system-ui}</style>",
             "<h1>Retrieved label evidence</h1><p>Candidate evidence only. No generated answer, label-status decision, or accuracy score has been produced.</p>",
             "<p>Establish reference evidence from the full source labels before scoring configurations. Current snapshots do not reconstruct historical labels.</p>"]
    for row in results:
        parts += [f"<article><h2>{esc(row['query_id'])}: {esc(row['configuration'])}</h2>", f"<p>{esc(row['query'])}</p>"]
        for match in row["matches"]:
            metadata = match["metadata"]
            parts += [f"<h3>Retrieved rank {match['retrieved_rank']} — {esc(metadata['section'])}</h3>",
                      f"<p>{esc(metadata['drug'])}; {esc(metadata.get('formulation',''))}; "
                      f"{esc(metadata.get('document_type',''))}; version {esc(metadata['label_version'])}; "
                      f"effective {esc(metadata['effective_time'])}</p>",
                      f"<a href='{esc(metadata['source_api_url'])}'>Exact source record</a>",
                      f"<pre>{esc(match['text'])}</pre>"]
        parts.append("</article>")
    parts.append("</html>")
    Path(path).write_text("\n".join(parts), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--project", required=True)
    parser.add_argument("--source-run")
    parser.add_argument("--signals-dir")
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--model-cache", required=True)
    parser.add_argument("--queries-per-drug", type=int, default=2)
    parser.add_argument("--expected-account")
    parser.add_argument("--allow-local-validation", action="store_true")
    parser.add_argument("--only-drug", help="Local smoke tests only; omitted in the AWS workflow.")
    args = parser.parse_args()
    project = Path(args.project).resolve()
    if args.source_run:
        source = Path(args.source_run).resolve()
    else:
        candidates = sorted(path for path in (project / "runs").glob("*")
                            if (path / "chunking/chunks_128.jsonl").exists() and (path / "aws_runtime.json").exists())
        if not candidates:
            raise ValueError("No completed AWS label/chunking run found.")
        source = candidates[-1]
    if not args.allow_local_validation:
        runtime = json.loads((source / "aws_runtime.json").read_text(encoding="utf-8"))
        if args.expected_account and runtime["aws_account"] != args.expected_account:
            raise ValueError("The source preparation run belongs to a different AWS account.")
    if args.only_drug and not args.allow_local_validation:
        raise ValueError("only-drug is reserved for explicit local validation.")
    output = Path(args.out_dir).resolve()
    output.mkdir(parents=True, exist_ok=True)
    signals, input_report = read_signals(args.signals_dir or project / "inputs/top_signals", project / "drug_lookup.csv")
    if args.only_drug:
        signals = [row for row in signals if row["drug"] == args.only_drug]
    questions = make_questions(signals, args.queries_per_drug)
    if not questions:
        raise ValueError("No evaluation questions selected.")
    (output / "signal_input_report.json").write_text(json.dumps(input_report, indent=2), encoding="utf-8")
    write_jsonl(output / "questions.jsonl", questions)
    reference = [{**{key: q[key] for key in ("query_id", "drug", "reaction", "year", "quarter", "rank", "query")},
                  "reference_label_status": "", "reference_label_id": "", "reference_section": "",
                  "reference_quote": "", "key_points": "", "reference_reviewer": "", "reference_status": "needs_manual_review"}
                 for q in questions]
    write_csv(output / "reference_questions_template.csv", reference)
    from model_download import ensure_model
    graph = ensure_model(args.model_cache, HERE / "model_weights.json")
    weights = json.loads((HERE / "model_weights.json").read_text(encoding="utf-8"))
    tokenizer_manifest = json.loads((project / "model_tokenizer/model_manifest.json").read_text(encoding="utf-8"))
    if tokenizer_manifest["revision"] != weights["revision"]:
        raise ValueError("The preparation tokenizer and embedding model revisions differ.")
    for name, spec in tokenizer_manifest["files"].items():
        if hashlib.sha256((project / "model_tokenizer" / name).read_bytes()).hexdigest() != spec["sha256"]:
            raise ValueError("Prepared tokenizer checksum differs: " + name)
    model = MiniLM(graph, project / "model_tokenizer/tokenizer.json")
    print(f"Official MiniLM loaded on CPU. Queries selected: {len(questions)}", flush=True)
    import chromadb
    from chromadb.config import Settings
    client = chromadb.PersistentClient(path=str(output / "chroma"), settings=Settings(anonymized_telemetry=False))
    query_vectors = model.encode([row["drug"] + "\n" + row["query"] for row in questions])
    results, configurations = [], []
    for budget in (128, 224):
        chunks = read_jsonl(source / f"chunking/chunks_{budget}.jsonl")
        if args.only_drug:
            chunks = [row for row in chunks if row["metadata"]["drug"] == args.only_drug]
        if any(row["metadata"]["model_revision"] != weights["revision"] for row in chunks):
            raise ValueError("Chunk tokenizer revision and embedding model revision differ.")
        collection = client.create_collection(name=f"label_chunks_{budget}", embedding_function=None,
                                              configuration={"hnsw": {"space": "cosine"}})
        started = time.perf_counter()
        for offset in range(0, len(chunks), 64):
            batch = chunks[offset:offset + 64]
            embeddings = model.encode([row["embedding_text"] for row in batch])
            collection.add(ids=[row["id"] for row in batch], documents=[row["text"] for row in batch],
                           metadatas=[row["metadata"] for row in batch], embeddings=embeddings.tolist())
            print(f"{budget}: indexed {min(offset + len(batch),len(chunks))}/{len(chunks)}", flush=True)
        if collection.count() != len(chunks):
            raise AssertionError("Persistent index count differs from the chunk input.")
        build_seconds = time.perf_counter() - started
        by_drug = Counter(row["metadata"]["drug"] for row in chunks)
        for index, question in enumerate(questions):
            started = time.perf_counter()
            found = collection.query(query_embeddings=[query_vectors[index].tolist()], n_results=min(3, by_drug[question["drug"]]),
                                     where={"drug": question["drug"]}, include=["documents", "metadatas", "distances"])
            matches = []
            for position, identifier in enumerate(found["ids"][0]):
                metadata = found["metadatas"][0][position]
                if metadata["drug"] != question["drug"]:
                    raise AssertionError("Drug filter failed.")
                matches.append({"retrieved_rank": position + 1, "chunk_id": identifier,
                                "distance": float(found["distances"][0][position]),
                                "text": found["documents"][0][position], "metadata": metadata})
            results.append({"query_id": question["query_id"], "drug": question["drug"], "reaction": question["reaction"],
                            "query": question["query"], "configuration": f"minilm_input_{budget}", "matches": matches,
                            "retrieval_ms_excluding_query_embedding": (time.perf_counter() - started) * 1000})
        configurations.append({"configuration": f"minilm_input_{budget}", "collection": collection.name,
                               "indexed_chunks": collection.count(), "index_build_seconds": build_seconds,
                               "retrieval_hit_at_3": "", "retrieval_mrr_at_3": "", "status": "pending_reference_annotation"})
    write_jsonl(output / "retrieval_results.jsonl", results)
    write_csv(output / "configuration_results.csv", configurations)
    write_review_html(output / "retrieved_evidence.html", results)
    (output / "source_labels.jsonl").write_bytes((source / "labels/labels.jsonl").read_bytes())
    summary = {"created_at": datetime.now(timezone.utc).isoformat(),
               "execution_location": "LOCAL VALIDATION ONLY" if args.allow_local_validation else "AWS runtime; see aws_runtime.json",
               "python_version": platform.python_version(), "source_preparation_run": str(source),
               "model": weights["model"], "model_revision": weights["revision"], "onnx_sha256": weights["sha256"],
               "embedding_dimensions": 384, "maximum_observed_input_tokens": model.max_observed_tokens,
               "questions": len(questions), "signal_input": input_report, "configurations": configurations,
               "gold_reference_status": "pending_manual_review", "llm_answer_generation": "not_run",
               "selection_status": "No winner selected. Similarity distances are not accuracy scores."}
    (output / "retrieval_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print(json.dumps(summary, indent=2), flush=True)


if __name__ == "__main__":
    main()
