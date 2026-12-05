"""Score retrieved evidence only after reference annotations have been reviewed.

This is not an LLM-answer, safety-status, or clinical-accuracy evaluator.
"""
import argparse
import csv
import json
from pathlib import Path
import unicodedata


def normalize(text):
    return " ".join(unicodedata.normalize("NFKC", text).casefold().split())


def read_jsonl(path):
    return [json.loads(line) for line in Path(path).read_text(encoding="utf-8").splitlines() if line.strip()]


def score(run, reference_path):
    run = Path(run)
    questions = {row["query_id"]: row for row in read_jsonl(run / "questions.jsonl")}
    labels = read_jsonl(run / "source_labels.jsonl")
    label_ids = {row["label_id"]: row for row in labels}
    with Path(reference_path).open(encoding="utf-8-sig", newline="") as handle:
        references = list(csv.DictReader(handle))
    seen, positives, statuses = set(), {}, {"labeled": 0, "not_labeled": 0, "uncertain": 0}
    for row in references:
        qid = row["query_id"]
        if qid not in questions or qid in seen:
            raise ValueError("Unknown or repeated reference query ID: " + qid)
        seen.add(qid)
        if row.get("reference_status", "").strip().lower() != "reviewed" or not row.get("reference_reviewer", "").strip():
            raise ValueError("Every reference row must be reviewed and name its reference reviewer.")
        status = row.get("reference_label_status", "").strip().lower().replace(" ", "_")
        if status not in statuses:
            raise ValueError("Use labeled / not_labeled / uncertain.")
        statuses[status] += 1
        if status != "labeled":
            continue
        label = label_ids.get(row.get("reference_label_id", "").strip())
        section = row.get("reference_section", "").strip()
        quote = normalize(row.get("reference_quote", ""))
        if not label or label["drug"] != questions[qid]["drug"] or not quote:
            raise ValueError("A labeled reference needs a matching drug/document and a verbatim evidence quote.")
        if quote not in normalize(label["sections"].get(section, "")):
            raise ValueError("Reference quote is not present in the specified source section: " + qid)
        # Accept the same verified evidence in another selected formulation, if present.
        acceptable = {item["label_id"] for item in labels if item["drug"] == label["drug"]
                      and quote in normalize(item["sections"].get(section, ""))}
        positives[qid] = {"quote": quote, "section": section, "label_ids": acceptable}
    if set(questions) != seen:
        raise ValueError("The reference sheet must cover the same selected questions for both configurations.")
    if not positives:
        raise ValueError("No reviewed labeled references are available for evidence-retrieval metrics.")
    results = read_jsonl(run / "retrieval_results.jsonl")
    configurations = sorted({row["configuration"] for row in results})
    metrics, details = [], []
    for configuration in configurations:
        hits1, hits3, reciprocal = 0, 0, 0.0
        selected = {row["query_id"]: row for row in results if row["configuration"] == configuration}
        if not set(positives).issubset(selected):
            raise ValueError("A configuration is missing reference queries.")
        for qid, key in positives.items():
            first = None
            for match in selected[qid]["matches"][:3]:
                metadata = match["metadata"]
                if (metadata["label_id"] in key["label_ids"] and metadata["section"] == key["section"]
                        and key["quote"] in normalize(match["text"])):
                    first = match["retrieved_rank"]
                    break
            hits1 += first == 1
            hits3 += first is not None
            reciprocal += 1.0 / first if first else 0.0
            details.append({"configuration": configuration, "query_id": qid, "first_relevant_rank": first})
        count = len(positives)
        metrics.append({"configuration": configuration, "positive_reference_queries": count,
                        "hit_at_1": hits1 / count, "hit_at_3": hits3 / count, "mrr_at_3": reciprocal / count})
    ranked = sorted(metrics, key=lambda row: (row["hit_at_3"], row["mrr_at_3"]), reverse=True)
    tied = len(ranked) > 1 and (ranked[0]["hit_at_3"], ranked[0]["mrr_at_3"]) == (ranked[1]["hit_at_3"], ranked[1]["mrr_at_3"])
    report = {"metric_scope": "Verified evidence-span retrieval on reviewed labeled references; not answer accuracy.",
              "reference_status_counts": statuses, "negative_and_uncertain_excluded_from_evidence_hit_metrics": True,
              "all_configurations": metrics, "winner": None if tied else ranked[0]["configuration"],
              "runner_up": None if tied or len(ranked) < 2 else ranked[1]["configuration"],
              "tie": tied, "selection_rule": "Higher Hit@3, then higher MRR@3. Equal scores remain a tie.",
              "hit_at_3_margin": ranked[0]["hit_at_3"] - ranked[1]["hit_at_3"] if len(ranked) > 1 else None,
              "mrr_at_3_margin": ranked[0]["mrr_at_3"] - ranked[1]["mrr_at_3"] if len(ranked) > 1 else None,
              "details": details, "human_answer_scoring_and_inter_rater_agreement": "separate pending step"}
    (run / "retrieval_metrics.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    with (run / "retrieval_metrics.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(metrics[0]))
        writer.writeheader()
        writer.writerows(metrics)
    return report


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", required=True)
    parser.add_argument("--references", required=True)
    args = parser.parse_args()
    print(json.dumps(score(args.run, args.references), indent=2))
