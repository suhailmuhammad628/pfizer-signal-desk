"""Fetch reviewed FDA label mappings without installing chunking dependencies.

python fetch_labels.py --manifest drugs.confirmed_subset.json --out-dir fetched_labels
This step only fetches and organizes labels; it does not chunk or embed them.
"""
from __future__ import annotations

import argparse
import csv
from datetime import datetime, timezone
import html
import json
from pathlib import Path
import sys
from urllib.parse import urlencode

from label_pipeline import (API, PRIMARY_SECTIONS, as_list, fetch_label_candidates,
                            load_manifest, read_export, section_texts, select_label, write_jsonl)


def prepare_label(spec, raw, processed_at, source_mode):
    sections = section_texts(raw, spec)
    names = raw.get("openfda", {})
    return {
        "drug": spec["drug"],
        "generic_name": spec["drug"],
        "ingredient": spec.get("ingredient", spec["drug"].lower()),
        "match_term": spec.get("match_term", spec["drug"]),
        "scope_brand": spec.get("scope_brand", ""),
        "drug_class": spec.get("drug_class", ""),
        "is_pfizer": int(spec.get("is_pfizer", -1)),
        "formulation": spec.get("formulation", ""),
        "source_type": "openfda_spl",
        "document_type": spec.get("document_type", "prescribing_information"),
        "ingredient_match_basis": "harmonized_names" if (names.get("generic_name") or names.get("substance_name")) else "spl_product_data_elements",
        "brand_names": as_list(names.get("brand_name")),
        "manufacturer_names": as_list(names.get("manufacturer_name")),
        "label_set_id": raw["set_id"],
        "label_id": raw["id"],
        "label_version": str(raw["version"]),
        "effective_time": raw["effective_time"],
        "source_api_url": API + "?" + urlencode({"search": f'id:"{raw["id"]}"', "limit": 1}),
        "source_label_url": "https://dailymed.nlm.nih.gov/dailymed/drugInfo.cfm?setid=" + raw["set_id"],
        "source_mode": source_mode,
        "retrieved_at": processed_at if source_mode == "openfda_api" else "",
        "processed_at": processed_at,
        "sections": sections,
        "missing_primary_sections": [name for name in PRIMARY_SECTIONS if name not in sections],
    }


def write_preview(path, labels, expected):
    esc = lambda value: html.escape(str(value))
    parts = ["<!doctype html><html lang='en'><meta charset='utf-8'>",
             "<title>Fetched FDA labels</title><style>",
             "body{font:16px/1.6 system-ui;max-width:1040px;margin:36px auto;padding:0 20px;color:#17243a}",
             "article{border:1px solid #ccd5df;border-radius:8px;padding:22px;margin:22px 0}",
             "pre{white-space:pre-wrap;overflow-wrap:anywhere;font:15px/1.65 system-ui}",
             "h1,h2,h3{color:#15315b}</style><h1>Fetched FDA labels</h1>",
             f"<p>Prepared {len({row['drug'] for row in labels})} drugs / {len(labels)} label documents. Team scope target: {expected}. "
             "This preview contains selected safety sections, before chunking or embeddings.</p>",
             "<p>These are fetched label snapshots; they do not reconstruct historical label status for each FAERS quarter.</p>"]
    for label in labels:
        parts += [f"<article><h2>{esc(label['drug'])}</h2>",
                  f"<p>Brand: {esc('; '.join(label['brand_names']))}<br>",
                  f"Manufacturer: {esc('; '.join(label['manufacturer_names']))}<br>",
                  f"Formulation: {esc(label.get('formulation', ''))}; document type: {esc(label.get('document_type', ''))}<br>",
                  f"Version: {esc(label['label_version'])}; effective date: {esc(label['effective_time'])}<br>",
                  f"Set ID: {esc(label['label_set_id'])}</p>",
                  f"<p><a href='{esc(label['source_api_url'])}'>Exact openFDA record</a> · "
                  f"<a href='{esc(label['source_label_url'])}'>DailyMed label set</a></p>"]
        for section, text in label["sections"].items():
            parts += [f"<h3>{esc(section)}</h3><pre>{esc(text)}</pre>"]
        parts.append("</article>")
    parts.append("</html>")
    Path(path).write_text("\n".join(parts), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--expected-drugs", type=int, default=15)
    parser.add_argument("--source-json", help="Reuse an existing raw FDA JSON/JSONL export, optionally gzip-compressed.")
    args = parser.parse_args()
    specs = load_manifest(args.manifest)
    scoped_drugs = {row["drug"] for row in specs}
    if args.expected_drugs < len(scoped_drugs):
        parser.error("expected-drugs is smaller than the manifest; check the intended scope.")
    exported = read_export(args.source_json) if args.source_json else None
    source_mode = "local_export" if exported is not None else "openfda_api"
    processed_at = datetime.now(timezone.utc).isoformat()
    raws, labels = [], []
    for spec in specs:
        print("Fetching " + spec["drug"] + "...", flush=True)
        candidates = exported if exported is not None else fetch_label_candidates(spec)
        raw = select_label(spec, candidates)
        raws.append(raw)
        labels.append(prepare_label(spec, raw, processed_at, source_mode))
    output = Path(args.out_dir)
    output.mkdir(parents=True, exist_ok=True)
    write_jsonl(output / "raw_labels.jsonl", raws)
    write_jsonl(output / "labels.jsonl", labels)
    inventory = []
    for label in labels:
        inventory.append({
            "drug": label["drug"], "brand_names": "; ".join(label["brand_names"]),
            "match_term": label["match_term"], "scope_brand": label["scope_brand"],
            "drug_class": label["drug_class"], "is_pfizer": label["is_pfizer"],
            "formulation": label["formulation"], "document_type": label["document_type"],
            "ingredient_match_basis": label["ingredient_match_basis"],
            "manufacturer_names": "; ".join(label["manufacturer_names"]),
            "label_set_id": label["label_set_id"], "label_id": label["label_id"],
            "label_version": label["label_version"], "effective_time": label["effective_time"],
            "sections": "; ".join(label["sections"]),
            "section_characters": sum(len(text) for text in label["sections"].values()),
            "missing_primary_sections": "; ".join(label["missing_primary_sections"]),
            "source_api_url": label["source_api_url"],
        })
    with (output / "label_inventory.csv").open("w", encoding="utf-8-sig", newline="") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(inventory[0]))
        writer.writeheader()
        writer.writerows(inventory)
    report = {
        "processed_at": processed_at, "source_mode": source_mode,
        "manifest_drugs": list(dict.fromkeys(spec["drug"] for spec in specs)),
        "fetched_drug_count": len({row["drug"] for row in labels}),
        "fetched_label_count": len(labels), "expected_team_drug_count": args.expected_drugs,
        "remaining_drug_count": args.expected_drugs - len({row["drug"] for row in labels}),
        "all_manifest_drugs_fetched": {row["drug"] for row in labels} == scoped_drugs,
        "all_manifest_labels_fetched": len(labels) == len(specs),
        "team_scope_count_reached": len({row["drug"] for row in labels}) == args.expected_drugs,
        "scope_note": "Match the manifest to the team's scope CSV. Several formulations can belong to one drug.",
        "label_time_basis": "Fetched snapshot, not historical-quarter labeling.",
        "labels": inventory,
    }
    (output / "label_fetch_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    write_preview(output / "labels_preview.html", labels, args.expected_drugs)
    print(json.dumps({"fetched_drugs": len({row["drug"] for row in labels}), "fetched_labels": len(labels), "expected_team_drugs": args.expected_drugs,
                      "out_dir": str(output)}))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError) as error:
        print("ERROR: " + str(error), file=sys.stderr)
        sys.exit(1)
