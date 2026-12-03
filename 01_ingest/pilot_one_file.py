# pilot_one_file.py
# This python file does a test run on one 2024q1 file: it first downloads it, then it converts to JSON Lines and finally times it,
# to see if the full load is doable. It also saves a 500-report sample in data/sample/

import os
import time
import gzip
import json
import zipfile
import requests
import ijson
import pandas as pd

# We are using this sample for the team
SAMPLE_SIZE = 500

manifest = pd.read_csv("faers_manifest.csv")
first = manifest[manifest["quarter"] == "2024q1"].iloc[0]
url = first["file"]
print("[INFO] File:", url)
print("[INFO] Listed records:", first["records"], "| zipped MB:", first["size_mb"])

# download in 1 MB chunks
t0 = time.time()
zip_path = "pilot_part.json.zip"
with requests.get(url, stream=True, timeout=300) as r:
    r.raise_for_status()
    with open(zip_path, "wb") as f:
        for chunk in r.iter_content(chunk_size=1024 * 1024):
            f.write(chunk)
t1 = time.time()
print("[INFO] Download: %.1f s" % (t1 - t0))

# the zip has one huge JSON document, so read it with ijson one report at a time
os.makedirs("../data/sample", exist_ok=True)
count = 0
with zipfile.ZipFile(zip_path) as z:
    inner = z.namelist()[0]
    unzipped_mb = z.getinfo(inner).file_size / 1e6
    with z.open(inner) as src, \
         gzip.open("pilot_part.jsonl.gz", "wt", encoding="utf-8") as out, \
         gzip.open("../data/sample/faers_sample_2024q1.jsonl.gz", "wt", encoding="utf-8") as sample:
        for report in ijson.items(src, "results.item", use_float=True):
            line = json.dumps(report)
            out.write(line + "\n")
            if count < SAMPLE_SIZE:
                sample.write(line + "\n")
            count += 1
t2 = time.time()

print("[INFO] Unzipped JSON size: %.0f MB" % unzipped_mb)
print("[INFO] Reports written: %d (manifest says %d)" % (count, first["records"]))
print("[INFO] Stream + convert: %.1f s (ijson backend: %s)" % (t2 - t1, ijson.backend))
print("[INFO] JSON Lines .gz size: %.1f MB" % (os.path.getsize("pilot_part.jsonl.gz") / 1e6))

# This checks the fields of one report
with gzip.open("../data/sample/faers_sample_2024q1.jsonl.gz", "rt", encoding="utf-8") as f:
    one = json.loads(f.readline())
print("[INFO] Report fields:", list(one.keys()))
print("[INFO] Patient fields:", list(one["patient"].keys()))

# This gives us a rough time estimate for 2024-2025 (convert time only)
files_a = (manifest["quarter"] >= "2024").sum()
convert_s = t2 - t1
print("[INFO] Phase A files:", files_a)
print("[INFO] Convert-only estimate: one at a time ~ %.1f h | 4 in parallel ~ %.1f h"
      % (files_a * convert_s / 3600, files_a * convert_s / 3600 / 4))