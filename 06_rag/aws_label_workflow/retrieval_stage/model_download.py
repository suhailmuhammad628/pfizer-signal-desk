"""Download the official pinned ONNX graph, verify it, and reuse the cache."""
import argparse
import hashlib
import json
from pathlib import Path
import time
from urllib.request import Request, urlopen


def sha256(path):
    digest = hashlib.sha256()
    with Path(path).open("rb") as handle:
        for block in iter(lambda: handle.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def ensure_model(cache, manifest_path):
    spec = json.loads(Path(manifest_path).read_text(encoding="utf-8"))
    cache = Path(cache)
    cache.mkdir(parents=True, exist_ok=True)
    target = cache / "minilm.onnx"
    if target.exists() and sha256(target) == spec["sha256"]:
        return target
    temporary = cache / "minilm.onnx.part"
    for attempt in range(3):
        try:
            request = Request(spec["url"], headers={"User-Agent": "PfizerSignalDeskCourseProject/onnx-download"})
            with urlopen(request, timeout=60) as response, temporary.open("wb") as handle:
                while True:
                    block = response.read(1024 * 1024)
                    if not block:
                        break
                    handle.write(block)
            if temporary.stat().st_size != spec["bytes"] or sha256(temporary) != spec["sha256"]:
                raise ValueError("Official model size/hash verification failed.")
            temporary.replace(target)
            return target
        except Exception:
            if attempt == 2:
                raise
            time.sleep(2 ** attempt)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cache", required=True)
    parser.add_argument("--manifest", default=str(Path(__file__).with_name("model_weights.json")))
    args = parser.parse_args()
    print(ensure_model(args.cache, args.manifest))
