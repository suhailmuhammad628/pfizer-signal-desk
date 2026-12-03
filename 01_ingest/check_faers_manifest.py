# check_faers_manifest.py
# This python file reads openFDA's download list (download.json) and counts drug-event files,
# records and MB per quarter -> faers_manifest.csv. It will not download any data files.
# To run use this command: python check_faers_manifest.py

import requests
import pandas as pd

MANIFEST_URL = "https://api.fda.gov/download.json"
START_YEAR = 2016
END_YEAR = 2025

print("[INFO] Reading the openFDA download list...")
manifest = requests.get(MANIFEST_URL, timeout=60).json()

event = manifest["results"]["drug"]["event"]
print("[INFO] Export date:", event["export_date"])
print("[INFO] Total drug-event records in openFDA:", event["total_records"])

# one row per file ("partitions" in openFDA)
parts = pd.DataFrame(event["partitions"])
parts["records"] = parts["records"].astype(int)
parts["size_mb"] = parts["size_mb"].astype(float)

# quarter comes from the path, e.g. .../event/2024q1/drug-event-0001-of-0030.json.zip
parts["quarter"] = parts["file"].str.extract(r"/event/(\d{4}q\d)/", expand=False)
parts = parts.dropna(subset=["quarter"])
parts["year"] = parts["quarter"].str[:4].astype(int)

window = parts[(parts["year"] >= START_YEAR) & (parts["year"] <= END_YEAR)]

summary = (window.groupby("quarter")
           .agg(files=("file", "count"),
                records=("records", "sum"),
                zipped_mb=("size_mb", "sum"))
           .reset_index())
print(summary.to_string(index=False))

phase_a = summary[summary["quarter"] >= "2024"]
print("[INFO] Phase A (2024-2025): files =", phase_a["files"].sum(),
      "| records =", phase_a["records"].sum(),
      "| zipped MB =", round(phase_a["zipped_mb"].sum()))
print("[INFO] Full window (2016-2025): files =", summary["files"].sum(),
      "| records =", summary["records"].sum(),
      "| zipped MB =", round(summary["zipped_mb"].sum()))

# label and ndc sizes, just for reference
for name in ["label", "ndc"]:
    info = manifest["results"]["drug"][name]
    mb = sum(float(p["size_mb"]) for p in info["partitions"])
    print("[INFO] drug/" + name + ": files =", len(info["partitions"]), "| zipped MB =", round(mb))

window.to_csv("faers_manifest.csv", index=False)
print("[INFO] Saved faers_manifest.csv")