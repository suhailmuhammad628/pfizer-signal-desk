"""MiniLM-specific chunking preparation; no embedding weights or LLM are loaded.

Create two candidates, audit the old chunks, and preserve complete source text.
All budgets count the exact embedding input: drug + section + text + special tokens.
"""
from __future__ import annotations

import argparse
from collections import defaultdict
from datetime import datetime, timezone
import hashlib
import json
import csv
import os
from pathlib import Path
import platform
import re
import sys

vendor = Path(__file__).resolve().parent / "vendor"
if vendor.is_dir():
    sys.path.insert(0, str(vendor))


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


class ModelTokenizer:
    def __init__(self, model_dir):
        from tokenizers import Tokenizer
        model_dir = Path(model_dir)
        self.manifest = json.loads((model_dir / "model_manifest.json").read_text())
        for name, record in self.manifest["files"].items():
            if hashlib.sha256((model_dir / name).read_bytes()).hexdigest() != record["sha256"]:
                raise ValueError("Tokenizer checksum mismatch: " + name)
        self.limit = int(json.loads((model_dir / "sentence_bert_config.json").read_text())["max_seq_length"])
        self.tokenizer = Tokenizer.from_file(str(model_dir / "tokenizer.json"))
        self.tokenizer.no_truncation()
        self.tokenizer.no_padding()

    def content_count(self, text):
        return len(self.tokenizer.encode(text, add_special_tokens=False).ids)

    def input_count(self, drug, section, text):
        return len(self.tokenizer.encode(self.input_text(drug, section, text), add_special_tokens=True).ids)

    @staticmethod
    def input_text(drug, section, text):
        return drug + "\n" + section + "\n" + text


def merged_fragment_boundaries(text, model, minimum):
    ends = [match.end() for match in re.finditer(r"[.!?](?:\s+|$)|\n+", text)]
    if not ends or ends[-1] != len(text):
        ends.append(len(text))
    atoms, start = [], 0
    for end in ends:
        atoms.append((start, end, model.content_count(text[start:end])))
        start = end
    groups = []
    current = []
    for atom in atoms:
        if current and model.content_count(text[current[0][0]:current[-1][1]]) >= minimum:
            groups.append(current)
            current = []
        current.append(atom)
    if current:
        if groups and model.content_count(text[current[0][0]:current[-1][1]]) < minimum:
            groups[-1].extend(current)
        else:
            groups.append(current)
    observed = sum(tokens < minimum for _, _, tokens in atoms)
    merged = sum(sum(tokens < minimum for _, _, tokens in group) for group in groups if len(group) > 1)
    return [group[-1][1] for group in groups], {
        "short_fragments_observed": observed, "short_fragments_merged": merged,
        "short_fragments_retained_as_whole_section": observed - merged,
    }


def overlap_start(text, start, end, model, overlap):
    if not overlap:
        return end
    lo, hi, selected = start + 1, end, end
    while lo <= hi:
        mid = (lo + hi) // 2
        if model.content_count(text[mid:end]) <= overlap:
            selected, hi = mid, mid - 1
        else:
            lo = mid + 1
    while selected < end and selected and not text[selected - 1].isspace():
        selected += 1
    return max(start + 1, selected)


def make_windows(text, drug, section, model, budget, overlap=24, min_fragment=16, min_tail=32):
    if not 32 <= budget <= model.limit:
        raise ValueError("Chunk input budget must be between 32 and the model limit.")
    boundaries, stats = merged_fragment_boundaries(text, model, min_fragment)
    stats.update({"short_tail_merges": 0, "short_tail_rebalances": 0, "short_whole_sections_retained": 0})
    windows, start = [], 0
    while start < len(text):
        lo, hi, end = start + 1, len(text), start
        while lo <= hi:
            mid = (lo + hi) // 2
            if model.input_count(drug, section, text[start:mid]) <= budget:
                end, lo = mid, mid + 1
            else:
                hi = mid - 1
        if end == start:
            raise ValueError("The drug/section prefix leaves no room for source text.")
        if end < len(text):
            preferred = next((b for b in reversed(boundaries) if start < b <= end
                              and model.input_count(drug, section, text[start:b]) >= budget // 2), None)
            if preferred:
                end = preferred
            else:
                spaces = list(re.finditer(r"\s+", text[start:end]))
                if spaces:
                    candidate = start + spaces[-1].end()
                    if model.input_count(drug, section, text[start:candidate]) >= budget // 2:
                        end = candidate
        windows.append((start, end))
        if end == len(text):
            break
        start = overlap_start(text, start, end, model, overlap)
    if len(windows) == 1 and model.content_count(text) < min_tail:
        stats["short_whole_sections_retained"] = 1
    elif len(windows) > 1 and model.content_count(text[windows[-1][0]:]) < min_tail:
        previous_start = windows[-2][0]
        if model.input_count(drug, section, text[previous_start:]) <= budget:
            windows[-2:] = [(previous_start, len(text))]
            stats["short_tail_merges"] += 1
        else:
            # Redistribute text between the last two chunks instead of dropping evidence.
            cuts = [previous_start + m.end() for m in re.finditer(r"\s+", text[previous_start:])]
            middle = (previous_start + len(text)) // 2
            for cut in sorted(cuts, key=lambda c: abs(c - middle)):
                if (model.content_count(text[previous_start:cut]) >= min_tail
                        and model.content_count(text[cut:]) >= min_tail
                        and model.input_count(drug, section, text[previous_start:cut]) <= budget
                        and model.input_count(drug, section, text[cut:]) <= budget):
                    second_start = overlap_start(text, previous_start, cut, model, overlap)
                    while second_start < cut and model.input_count(drug, section, text[second_start:]) > budget:
                        second_start += 1
                    windows[-2:] = [(previous_start, cut), (second_start, len(text))]
                    stats["short_tail_rebalances"] += 1
                    break
            else:
                raise ValueError("Cannot safely rebalance a short final chunk; inspect this section.")
    cursor = 0
    for start, end in windows:
        if start > cursor or end <= start or model.input_count(drug, section, text[start:end]) > budget:
            raise AssertionError("Coverage, progress, or token-limit check failed.")
        cursor = max(cursor, end)
    if cursor != len(text):
        raise AssertionError("Source text not completely covered.")
    return windows, stats


def audit_old(path, output, model):
    if not path:
        return {"status": "not_requested"}
    rows = []
    for chunk in read_jsonl(path):
        metadata = chunk["metadata"]
        body_tokens = len(model.tokenizer.encode(chunk["text"], add_special_tokens=True).ids)
        input_tokens = model.input_count(metadata["drug"], metadata["section"], chunk["text"])
        rows.append({"chunk_id": chunk["id"], "drug": metadata["drug"], "section": metadata["section"],
                     "body_tokens_including_special": body_tokens,
                     "prefixed_input_tokens_including_special": input_tokens,
                     "body_would_exceed_limit": body_tokens > model.limit,
                     "prefixed_input_would_exceed_limit": input_tokens > model.limit})
    write_csv(output / "old_chunks_token_audit.csv", rows)
    return {"old_chunks": len(rows), "model_limit": model.limit,
            "body_would_exceed_limit": sum(row["body_would_exceed_limit"] for row in rows),
            "prefixed_input_would_exceed_limit": sum(row["prefixed_input_would_exceed_limit"] for row in rows)}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--labels", required=True)
    parser.add_argument("--output-dir", required=True)
    parser.add_argument("--model-dir", default="model_tokenizer")
    parser.add_argument("--old-chunks")
    parser.add_argument("--targets", nargs="+", type=int, default=[128, 224])
    args = parser.parse_args()
    model = ModelTokenizer(args.model_dir)
    labels = read_jsonl(args.labels)
    output = Path(args.output_dir)
    output.mkdir(parents=True, exist_ok=True)
    length_rows, comparisons = [], []
    for label in labels:
        for section, text in label["sections"].items():
            length_rows.append({"drug": label["drug"], "label_id": label["label_id"], "section": section,
                                "characters": len(text), "content_wordpieces": model.content_count(text),
                                "full_prefixed_input_tokens": model.input_count(label["drug"], section, text)})
    write_csv(output / "section_lengths.csv", length_rows)
    for budget in args.targets:
        chunks, aggregated = [], defaultdict(int)
        for label in labels:
            for section, text in label["sections"].items():
                windows, stats = make_windows(text, label["drug"], section, model, budget)
                for key, value in stats.items():
                    aggregated[key] += value
                for index, (start, end) in enumerate(windows):
                    body = text[start:end]
                    metadata = {key: value for key, value in label.items()
                                if key not in ("sections", "missing_primary_sections") and isinstance(value, (str, int, float, bool))}
                    metadata.update({"section": section, "start_char": start, "end_char": end,
                                     "section_chunk_index": index, "input_token_budget": budget,
                                     "model_input_tokens": model.input_count(label["drug"], section, body),
                                     "content_wordpieces": model.content_count(body),
                                     "embedding_model": model.manifest["model"], "model_revision": model.manifest["revision"],
                                     "source_section_field": "boxed_warning" if section == "eua_mandatory_requirements" else section})
                    key = json.dumps([label["drug"], label["label_id"], section, budget, start, end,
                                      model.manifest["revision"], body], ensure_ascii=False)
                    chunks.append({"id": hashlib.sha256(key.encode()).hexdigest(), "text": body,
                                   "embedding_text": model.input_text(label["drug"], section, body), "metadata": metadata})
        if len({row["id"] for row in chunks}) != len(chunks):
            raise AssertionError("Duplicate chunk IDs.")
        write_jsonl(output / f"chunks_{budget}.jsonl", chunks)
        comparisons.append({"configuration": f"minilm_input_{budget}", "input_token_budget": budget,
                            "overlap_content_wordpieces": 24, "minimum_fragment_wordpieces": 16,
                            "minimum_tail_wordpieces": 32, "chunk_count": len(chunks),
                            "maximum_actual_input_tokens": max(row["metadata"]["model_input_tokens"] for row in chunks),
                            "would_exceed_model_limit": sum(row["metadata"]["model_input_tokens"] > model.limit for row in chunks),
                            **dict(aggregated), "retrieval_hit_at_3": "", "retrieval_mrr_at_3": "",
                            "retrieval_evaluation_status": "pending_reference_questions_and_embedding_run"})
        print(json.dumps(comparisons[-1]), flush=True)
    write_csv(output / "configuration_comparison.csv", comparisons)
    summary = {"created_at": datetime.now(timezone.utc).isoformat(), "python_version": platform.python_version(),
               "platform": platform.system(), "aws_execution_env": os.environ.get("AWS_EXECUTION_ENV", "not_set"),
               "embedding_model": model.manifest["model"], "model_revision": model.manifest["revision"],
               "model_input_limit": model.limit, "drug_count": len({row["drug"] for row in labels}),
               "label_document_count": len(labels), "section_count": len(length_rows),
               "all_section_text_covered": True, "old_chunk_audit": audit_old(args.old_chunks, output, model),
               "configurations": comparisons,
               "selection_status": "No winner selected. Retrieval evaluation and human scoring remain pending."}
    (output / "run_summary.json").write_text(json.dumps(summary, indent=2), encoding="utf-8")
    print("Completed tokenizer audit and candidate chunking. Retrieval evaluation is still pending.")


if __name__ == "__main__":
    main()
