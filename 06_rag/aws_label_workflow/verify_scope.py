"""Check the live S3 scope against the pinned label manifest before processing."""
import csv
import json
import sys

with open(sys.argv[1], encoding="utf-8-sig", newline="") as handle:
    rows = list(csv.DictReader(handle))
with open(sys.argv[2], encoding="utf-8") as handle:
    manifest = json.load(handle)
source = {row["ingredient"].upper(): row for row in rows}
if len(rows) != 15 or len(source) != 15:
    raise ValueError("The live scope is not the expected 15 unique ingredients.")
if set(source) != {row["drug"] for row in manifest["drugs"]}:
    raise ValueError("The live scope differs from the pinned manifest; review before fetching.")
for item in manifest["drugs"]:
    expected = source[item["drug"]]
    for field, value in [("match_term", item["match_term"]), ("brand", item["scope_brand"]),
                         ("drug_class", item["drug_class"]), ("is_pfizer", str(item["is_pfizer"]))]:
        if expected[field] != value:
            raise ValueError("Scope field differs: " + item["drug"] + " / " + field)
print("Live S3 scope matches all 15 ingredients and their project metadata.")
