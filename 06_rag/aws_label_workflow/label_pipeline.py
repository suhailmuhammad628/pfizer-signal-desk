"""Fetch explicitly selected openFDA labels and produce section-aware RAG chunks.

Run: python label_pipeline.py --manifest drugs.example.json --out-dir demo
Reuse raw FDA JSON from a teammate with: --source-json exported_labels.jsonl.gz
This prepares evidence text; it does not classify safety signals or call an LLM.
"""
from __future__ import annotations

import argparse
import base64
import gzip
import hashlib
import html
from html.parser import HTMLParser
import json
import os
from pathlib import Path
import re
import sys
import time
from datetime import datetime, timezone
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen
from uuid import UUID


API = "https://api.fda.gov/drug/label.json"
PRIMARY_SECTIONS = ("boxed_warning", "warnings_and_cautions", "adverse_reactions")
STRATEGY = "section_sentence_char_windows_v1"


class LabelHTMLText(HTMLParser):
    """Keep table cells/rows separated when a safety field contains HTML."""
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.parts = []
        self.ignore = 0

    def handle_starttag(self, tag, attrs):
        if tag in ("script", "style"):
            self.ignore += 1
        if tag in ("p", "div", "tr", "li", "br", "table", "caption"):
            self.parts.append("\n")
        elif tag in ("td", "th"):
            self.parts.append(" | ")

    def handle_endtag(self, tag):
        if tag in ("script", "style"):
            self.ignore = max(0, self.ignore - 1)
        if tag in ("p", "div", "tr", "li", "table", "caption"):
            self.parts.append("\n")

    def handle_data(self, data):
        if not self.ignore:
            self.parts.append(data)


def normalize_text(value):
    text = str(value).replace("\r\n", "\n").replace("\r", "\n")
    if re.search(r"</?(?:table|tr|td|th|p|div|br|li|sup|sub)\b", text, re.I):
        parser = LabelHTMLText()
        parser.feed(text)
        text = "".join(parser.parts)
    text = html.unescape(text).replace("\xa0", " ")
    text = re.sub(r"[ \t\f\v]+", " ", text)
    text = re.sub(r" *\n *", "\n", text)
    return re.sub(r"\n{3,}", "\n\n", text).strip()


def as_list(value):
    if value is None:
        return []
    return value if isinstance(value, list) else [value]


def normalized_name(value):
    return re.sub(r"[^A-Z0-9]+", " ", str(value).upper()).strip()


def load_manifest(path):
    payload = json.loads(Path(path).read_text(encoding="utf-8-sig"))
    rows = payload.get("drugs", []) if isinstance(payload, dict) else payload
    if not rows:
        raise ValueError("Manifest has no drugs. Use the team's confirmed list.")
    seen = set()
    for row in rows:
        row["drug"] = row["drug"].strip().upper()
        if not row.get("label_set_id"):
            raise ValueError(f"{row['drug']}: select a label_set_id first; do not take the first API hit.")
        identity = (row["drug"], row["label_set_id"])
        if identity in seen:
            raise ValueError("Duplicate drug/label-set mapping: " + row["drug"])
        seen.add(identity)
        UUID(row["label_set_id"])
        if row.get("label_id"):
            UUID(row["label_id"])
    return rows


def fetch_label_candidates(spec):
    field, value = ("id", spec["label_id"]) if spec.get("label_id") else ("set_id", spec["label_set_id"])
    url = API + "?" + urlencode({"search": f'{field}:"{value}"', "limit": 100})
    headers = {"User-Agent": "PfizerSignalDeskCourseProject/label-chunking"}
    api_key = os.environ.get("OPENFDA_API_KEY")
    if api_key:
        headers["Authorization"] = "Basic " + base64.b64encode((api_key + ":").encode()).decode()
    for attempt in range(4):
        try:
            with urlopen(Request(url, headers=headers), timeout=25) as response:
                return json.load(response).get("results", [])
        except HTTPError as error:
            if error.code not in (429, 500, 502, 503, 504) or attempt == 3:
                raise RuntimeError(f"openFDA HTTP {error.code} for {spec['drug']}") from error
        except (URLError, TimeoutError) as error:
            if attempt == 3:
                raise RuntimeError(f"Cannot fetch {spec['drug']}: {error}") from error
        time.sleep(2 ** attempt)
    return []


def read_export(path):
    path = Path(path)
    opener = gzip.open if path.suffix.lower() == ".gz" else open
    with opener(path, "rt", encoding="utf-8-sig") as handle:
        text = handle.read()
    try:
        payload = json.loads(text)
    except json.JSONDecodeError:
        return [json.loads(line) for line in text.splitlines() if line.strip()]
    if isinstance(payload, list):
        return payload
    return payload["results"] if "results" in payload else [payload]


def select_label(spec, candidates):
    matches = [row for row in candidates if row.get("set_id") == spec["label_set_id"]]
    if spec.get("label_id"):
        matches = [row for row in matches if row.get("id") == spec["label_id"]]
    if not matches:
        raise ValueError(f"No explicitly selected label found for {spec['drug']}")
    def version_key(row):
        version = str(row.get("version", "0"))
        return str(row.get("effective_time", "")), int(version) if version.isdigit() else 0
    label = max(matches, key=version_key)
    for key in ("id", "set_id", "version", "effective_time"):
        if not label.get(key):
            raise ValueError(f"{spec['drug']}: label is missing {key}")
    names = label.get("openfda", {})
    harmonized = as_list(names.get("generic_name")) + as_list(names.get("substance_name"))
    if harmonized:
        searchable = " " + normalized_name(" ".join(harmonized)) + " "
    else:
        # Some genuine SPLs (e.g. the Lagevrio EUA fact sheet) lack harmonization.
        # Fall back only to product-identification text, not general safety prose.
        product_text = " ".join(as_list(label.get("spl_product_data_elements")))
        searchable = " " + normalized_name(product_text) + " "
        brand = spec.get("scope_brand")
        if not brand or " " + normalized_name(brand) + " " not in searchable:
            raise ValueError(f"{spec['drug']}: missing harmonized names; verified product-brand mapping required.")
    terms = spec.get("ingredient_terms") or spec["drug"].split("/")
    if any(" " + normalized_name(term) + " " not in searchable for term in terms):
        raise ValueError(f"{spec['drug']}: label ingredient metadata does not match; review the mapping.")
    return label


def section_texts(label, spec=None):
    fields = list(PRIMARY_SECTIONS)
    if not label.get("warnings_and_cautions") and label.get("warnings"):
        fields.append("warnings")
    fields += [field + "_table" for field in fields]
    result = {}
    for field in fields:
        paragraphs = [normalize_text(value) for value in as_list(label.get(field))]
        text = "\n\n".join(value for value in paragraphs if value)
        if text:
            # An EUA mandatory-requirements box is not an approved-label boxed warning.
            name = "eua_mandatory_requirements" if (
                field == "boxed_warning" and spec and spec.get("document_type") == "eua_fact_sheet"
            ) else field
            result[name] = text
    if not result:
        raise ValueError("Selected label contains none of the requested safety sections.")
    return result


def token_count(encoding, text):
    return len(encoding.encode(text, disallowed_special=()))


def chunk_windows(text, encoding, max_tokens=400, overlap_tokens=60):
    """Character offsets preserve Unicode; prefer sentence or paragraph endings.

    Short final chunks are retained. No chunks mix drugs, versions, or sections.
    """
    if max_tokens < 32 or overlap_tokens < 0 or overlap_tokens >= max_tokens:
        raise ValueError("Require max_tokens >= 32 and 0 <= overlap_tokens < max_tokens.")
    start = 0
    while start < len(text):
        lo, hi = start + 1, len(text)
        end = start
        while lo <= hi:
            mid = (lo + hi) // 2
            if token_count(encoding, text[start:mid]) <= max_tokens:
                end, lo = mid, mid + 1
            else:
                hi = mid - 1
        if end == start:
            raise ValueError("A character cannot fit in the configured token limit.")
        if end < len(text):
            minimum = max(overlap_tokens + 1, max_tokens // 2)
            boundaries = [start + m.end() for m in re.finditer(r"[.!?](?:\s+|$)|\n\n", text[start:end])]
            preferred = next((p for p in reversed(boundaries)
                              if token_count(encoding, text[start:p]) >= minimum), None)
            if preferred:
                end = preferred
            else:
                spaces = list(re.finditer(r"\s+", text[start:end]))
                if spaces:
                    candidate = start + spaces[-1].end()
                    if token_count(encoding, text[start:candidate]) >= minimum:
                        end = candidate
        yield start, end, text[start:end]
        if end == len(text):
            break
        if not overlap_tokens:
            start = end
            continue
        lo, hi, next_start = start + 1, end, end
        while lo <= hi:
            mid = (lo + hi) // 2
            if token_count(encoding, text[mid:end]) <= overlap_tokens:
                next_start, hi = mid, mid - 1
            else:
                lo = mid + 1
        # Move forward to a word boundary without increasing the overlap budget.
        while next_start < end and next_start > 0 and not text[next_start - 1].isspace():
            next_start += 1
        start = max(start + 1, next_start)


def make_chunks(spec, label, encoding, retrieved_at, max_tokens, overlap_tokens):
    names = label.get("openfda", {})
    source_api_url = API + "?" + urlencode({"search": f'id:"{label["id"]}"', "limit": 1})
    metadata = {
        "drug": spec["drug"], "generic_name": spec["drug"],
        "brand_names": "; ".join(as_list(names.get("brand_name"))),
        "manufacturer_names": "; ".join(as_list(names.get("manufacturer_name"))),
        "match_term": spec.get("match_term", spec["drug"]),
        "scope_brand": spec.get("scope_brand", ""),
        "drug_class": spec.get("drug_class", ""),
        "is_pfizer": int(spec.get("is_pfizer", -1)),
        "formulation": spec.get("formulation", ""),
        "source_type": "openfda_spl",
        "document_type": spec.get("document_type", "prescribing_information"),
        "ingredient_match_basis": "harmonized_names" if (names.get("generic_name") or names.get("substance_name")) else "spl_product_data_elements",
        "label_set_id": label["set_id"], "label_id": label["id"],
        "label_version": str(label["version"]), "effective_time": label["effective_time"],
        "source_api_url": source_api_url,
        "source_label_url": "https://dailymed.nlm.nih.gov/dailymed/drugInfo.cfm?setid=" + label["set_id"],
        "retrieved_at": retrieved_at, "tokenizer": encoding.name,
        "chunking_strategy": STRATEGY, "max_tokens": max_tokens, "overlap_tokens": overlap_tokens,
    }
    sections = section_texts(label, spec)
    chunks = []
    section_report = []
    for section, text in sections.items():
        cursor, total = 0, 0
        for index, (start, end, body) in enumerate(chunk_windows(text, encoding, max_tokens, overlap_tokens)):
            if start > cursor or body != text[start:end]:
                raise AssertionError("Text coverage or offsets failed.")
            count = token_count(encoding, body)
            if count > max_tokens:
                raise AssertionError("Token limit exceeded.")
            cursor = max(cursor, end)
            fingerprint = json.dumps([spec["drug"], label["id"], section, start, end, body,
                                      STRATEGY, encoding.name, max_tokens, overlap_tokens], ensure_ascii=False)
            identifier = hashlib.sha256(fingerprint.encode()).hexdigest()
            chunks.append({"id": identifier, "text": body, "metadata": {
                **metadata, "section": section, "section_chunk_index": index,
                "source_section_field": "boxed_warning" if section == "eua_mandatory_requirements" else section,
                "start_char": start, "end_char": end, "token_count": count,
                "section_text_sha256": hashlib.sha256(text.encode()).hexdigest(),
            }})
            total += 1
        if cursor != len(text):
            raise AssertionError("Section text was not fully covered.")
        section_report.append({"section": section, "characters": len(text),
                               "tokens": token_count(encoding, text), "chunks": total,
                               "coverage_complete": True})
    normalized_label = {**metadata, "sections": sections}
    summary = {"drug": spec["drug"], "label_set_id": label["set_id"],
               "label_id": label["id"], "label_version": str(label["version"]),
               "effective_time": label["effective_time"], "chunks": len(chunks),
               "missing_primary_sections": [key for key in PRIMARY_SECTIONS if key not in sections],
               "sections": section_report}
    return normalized_label, chunks, summary


def write_jsonl(path, rows):
    with Path(path).open("w", encoding="utf-8", newline="\n") as handle:
        for row in rows:
            handle.write(json.dumps(row, ensure_ascii=False) + "\n")


def write_preview(path, chunks, report):
    esc = lambda value: html.escape(str(value))
    parts = ["<!doctype html><html lang='en'><meta charset='utf-8'>",
             "<title>FDA label chunking preview</title><style>",
             "body{font:16px system-ui;max-width:1000px;margin:36px auto;padding:0 20px;color:#17243a}",
             "article{border:1px solid #ccd5df;border-radius:8px;padding:18px;margin:18px 0}",
             "pre{white-space:pre-wrap;overflow-wrap:anywhere;font:15px/1.6 system-ui}",
             "small{color:#42536b}h1,h2{color:#15315b}</style>",
             "<h1>FDA label chunking preview</h1>",
             f"<p>Processed drugs: {esc(', '.join(dict.fromkeys(row['drug'] for row in report['labels'])))}. "
             f"Labels: {report['label_count']}. Chunks: {report['chunk_count']}.</p>",
             "<p>This is a preprocessing preview. No embeddings, LLM answer, or label-status classification has been generated.</p>",
             "<p>Labels are the fetched snapshot, not reconstructed historical labels. Inspect table chunks in context before indexing.</p>"]
    for index, chunk in enumerate(chunks, 1):
        meta = chunk["metadata"]
        parts += [f"<article><h2>{index}. {esc(meta['drug'])} — {esc(meta['section'])}</h2>",
                  f"<small>{meta['token_count']} tokens · {esc(meta.get('formulation', ''))} · {esc(meta.get('document_type', ''))} · version {esc(meta['label_version'])} · "
                  f"effective {esc(meta['effective_time'])} · characters {meta['start_char']}–{meta['end_char']}</small>",
                  f"<p><a href='{esc(meta['source_api_url'])}'>Exact openFDA record</a> · "
                  f"<a href='{esc(meta['source_label_url'])}'>DailyMed label set</a></p>",
                  f"<pre>{esc(chunk['text'])}</pre></article>"]
    parts.append("</html>")
    Path(path).write_text("\n".join(parts), encoding="utf-8")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--out-dir", required=True)
    parser.add_argument("--source-json", help="Reuse raw openFDA JSON/JSONL, optionally gzip-compressed.")
    parser.add_argument("--max-tokens", type=int, default=400)
    parser.add_argument("--overlap-tokens", type=int, default=60)
    parser.add_argument("--encoding", default="cl100k_base")
    args = parser.parse_args()
    try:
        import tiktoken
    except ImportError:
        parser.error("Install the dependency first: python -m pip install -r requirements.txt")
    if args.max_tokens < 32 or not 0 <= args.overlap_tokens < args.max_tokens:
        parser.error("Require max-tokens >= 32 and 0 <= overlap-tokens < max-tokens.")
    encoding = tiktoken.get_encoding(args.encoding)
    specs = load_manifest(args.manifest)
    exported = read_export(args.source_json) if args.source_json else None
    retrieved_at = datetime.now(timezone.utc).isoformat()
    raw, labels, chunks, summaries = [], [], [], []
    for spec in specs:
        print(f"Processing {spec['drug']}...", flush=True)
        candidates = exported if exported is not None else fetch_label_candidates(spec)
        label = select_label(spec, candidates)
        normalized, new_chunks, summary = make_chunks(spec, label, encoding, retrieved_at,
                                                     args.max_tokens, args.overlap_tokens)
        raw.append(label)
        labels.append(normalized)
        chunks.extend(new_chunks)
        summaries.append(summary)
    if len({chunk["id"] for chunk in chunks}) != len(chunks):
        raise AssertionError("Duplicate chunk IDs.")
    output = Path(args.out_dir)
    output.mkdir(parents=True, exist_ok=True)
    report = {"created_at": retrieved_at, "python_version": sys.version.split()[0],
              "tokenizer": encoding.name, "chunking_strategy": STRATEGY,
              "max_tokens": args.max_tokens, "overlap_tokens": args.overlap_tokens,
              "label_count": len(labels), "chunk_count": len(chunks),
              "drug_count": len({row["drug"] for row in labels}),
              "unique_chunk_ids": True, "all_section_text_covered": True,
              "label_time_basis": "Fetched label snapshot; not historical-quarter label status.",
              "labels": summaries}
    write_jsonl(output / "raw_labels.jsonl", raw)
    write_jsonl(output / "labels.jsonl", labels)
    write_jsonl(output / "label_chunks.jsonl", chunks)
    (output / "chunking_report.json").write_text(json.dumps(report, indent=2), encoding="utf-8")
    write_preview(output / "chunk_preview.html", chunks, report)
    print(json.dumps({"labels": len(labels), "chunks": len(chunks), "output": str(output)}))


if __name__ == "__main__":
    try:
        main()
    except (ValueError, RuntimeError) as error:
        print("ERROR: " + str(error), file=sys.stderr)
        sys.exit(1)
