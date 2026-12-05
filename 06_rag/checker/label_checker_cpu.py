"""Run the first evidence-grounded label check on a CPU, using the existing retrieval run.

Upload beside label_checker.py in CloudShell, then run python3 ~/label_checker_cpu.py.
Uses public, pinned Qwen2.5-0.5B-Instruct weights. It does not call Bedrock or send
passages to a hosted model. The default run saves its answer in CloudShell and S3.
"""
import argparse
from datetime import datetime, timezone
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from urllib.parse import urlsplit
from urllib.request import urlopen
from uuid import uuid4

from label_checker import QUESTION, aws, latest_run, verified_inputs

REPO = "onnx-community/Qwen2.5-0.5B-Instruct"
REV = "22942cb7d7ba4cc81bb4673549ca4d4614469b5e"
FILES = {
    "onnx/model_quantized.onnx": (512096557, "41834041ab1b29eff9fc592f1a29a1844133aea35832ea9fa91682be13016100"),
    "tokenizer.json": (7031673, "a8506e7111b80c6d8635951a02eab0f4e1a8e4e5772da83846579e97b16f61bf"),
}
VERSION = "qwen-cited-choice-v1"
SYSTEM = ("Review the retrieved passages from a single medicine's safety label. Which passage directly "
          "documents the requested event as an adverse reaction or a safety warning? A condition being "
          "treated, a baseline measurement and a negated event do not qualify. Choose 0 when no "
          "passage is sufficient. Reply with just the option number.")


def ensure_weights(directory):
    directory.mkdir(parents=True, exist_ok=True, mode=0o700)
    for name, (size, digest) in FILES.items():
        path = directory / Path(name).name
        if path.is_file() and path.stat().st_size == size:
            with path.open("rb") as file:
                if hashlib.file_digest(file, "sha256").hexdigest() == digest:
                    continue
        if shutil.disk_usage(directory).free < size + 12_000_000:
            raise ValueError(f"Insufficient temporary disk space for {name} in {directory}")
        url = f"https://huggingface.co/{REPO}/resolve/{REV}/{name}?download=true"
        print(f"Downloading {path.name} ({size / 1e6:.0f} MB) ...", flush=True)
        partial = path.with_name(path.name + "." + uuid4().hex + ".part")
        try:
            hasher = hashlib.sha256()
            with urlopen(url, timeout=100) as response, partial.open("xb") as out:
                for block in iter(lambda: response.read(1 << 20), b""):
                    out.write(block)
                    hasher.update(block)
            if partial.stat().st_size != size or hasher.hexdigest() != digest:
                raise ValueError(f"Download integrity check failed for {name}.")
            partial.replace(path)
        finally:
            partial.unlink(missing_ok=True)


def spelling(text):
    # Limited UK/US spelling equivalence. Undetected synonyms go to manual review.
    return text.casefold().replace("rrhoea", "rrhea").replace("haem", "hem").replace("pnoea", "pnea")


def candidate_excerpt(text, event):
    term = r"(?<!\w)" + re.escape(spelling(event)) + r"(?!\w)"
    for sentence in re.split(r"(?<=[.!?])\s+(?=[A-Z0-9•])", text):
        if not re.search(term, spelling(sentence)):
            continue
        if re.search(r"\b(indicat(?:ed|ion)|treatment of|prevention of|baseline|primary endpoint)\b", sentence, re.I):
            continue
        if re.search(r"\b(no|without|did not|not associated|absence of|not observed|not reported|denied)\b", sentence, re.I):
            continue
        return sentence.strip()
    return None


def generate_choice(directory, row, sources, candidates):
    import numpy as np
    import onnxruntime as ort
    from tokenizers import Tokenizer

    tokenizer = Tokenizer.from_file(str(directory / "tokenizer.json"))
    allowed = [0, *candidates.keys()]
    digits = {n:tokenizer.encode(str(n), add_special_tokens=False).ids for n in allowed}
    if any(len(ids) != 1 for ids in digits.values()):
        raise ValueError("Unexpected tokenizer for digit-constrained generation.")
    options = ["0. Insufficient evidence."]
    for rank in candidates:
        source = sources[rank]
        options.append(f"{rank}. {source['section']} | {source['text']}")
    task = f"Drug: {row['drug']}\nRequested event: {row['reaction']}\n" + "\n".join(options)
    for marker in ("<|im_start|>", "<|im_end|>", "<|endoftext|>"):
        task = task.replace(marker, " ")
    chat = ("<|im_start|>system\n" + SYSTEM + "<|im_end|>\n<|im_start|>user\n" + task
            + "<|im_end|>\n<|im_start|>assistant\n")
    tokens = tokenizer.encode(chat, add_special_tokens=False).ids
    opts = ort.SessionOptions()
    opts.intra_op_num_threads = 2
    opts.inter_op_num_threads = 1
    opts.enable_cpu_mem_arena = False
    opts.enable_mem_pattern = False
    opts.graph_optimization_level = ort.GraphOptimizationLevel.ORT_ENABLE_BASIC
    opts.add_session_config_entry("session.disable_prepacking", "1")
    session = ort.InferenceSession(str(directory / "model_quantized.onnx"), opts,
                                   providers=["CPUExecutionProvider"])
    inputs = [x for x in session.get_inputs() if x.name.startswith("past_key_values.")]
    outputs = ["logits"] + [x.name.replace("past_key_values.", "present.") for x in inputs]
    state = {x.name:np.empty((1, x.shape[1], 0, x.shape[3]), dtype=np.float32) for x in inputs}
    # Small prompt blocks bound the peak size of the [sequence,vocabulary] logits tensor.
    for offset in range(0, len(tokens), 24):
        block = tokens[offset:offset+24]
        end = offset + len(block)
        logits, *values = session.run(outputs, {
            **state, "input_ids":np.array([block], dtype=np.int64),
            "attention_mask":np.ones((1, end), dtype=np.int64),
            "position_ids":np.arange(offset, end, dtype=np.int64)[None,:]})
        state = {x.name:value for x,value in zip(inputs, values, strict=True)}
        scores = {n:float(logits[0,-1,ids[0]]) for n,ids in digits.items()}
        del logits
    return max(allowed, key=scores.get)


def check(directory, row, sources):
    candidates = {}
    for rank, source in sources.items():
        quote = candidate_excerpt(source["text"], row["reaction"])
        if quote:
            candidates[rank] = quote
    choice = generate_choice(directory, row, sources, candidates) if candidates else 0
    flags = {"generation_ran":bool(candidates), "candidate_ranks":list(candidates),
             "model_selected_rank":choice, "review_status":"needs_human_review"}
    if choice == 0:
        return {**flags, "label_status":"uncertain", "citation_text_verified":False, "citation":None,
                "explanation":"The retrieved passages did not establish this safety finding under this check."}
    quote = candidates[choice]
    source = sources[choice]
    assert quote in source["text"]
    citation = {k:v for k,v in source.items() if k != "text"}
    citation.update(quote=quote, retrieved_rank=choice)
    explanation = (f"The {source['section'].replace('_', ' ')} section for {row['drug']} contains "
                   f"supporting text for {row['reaction']} in the cited passage.")
    return {**flags, "label_status":"labeled", "explanation":explanation,
            "citation_text_verified":True, "citation":citation}


def main():
    project = Path.home() / "aws_label_workflow"
    vendor = project / "retrieval_stage" / "vendor"
    if vendor.is_dir():
        sys.path.insert(0, str(vendor))
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--run", type=Path)
    parser.add_argument("--budget", type=int, choices=(128,224), default=128)
    parser.add_argument("--query-id", default=QUESTION)
    parser.add_argument("--cache", type=Path, default=Path(tempfile.gettempdir()) /
                        f"faers-qwen-{getattr(os, 'getuid', lambda: 'user')()}-{REV[:10]}")
    parser.add_argument("--local-only", action="store_true", help="Save a local result without accessing AWS.")
    args = parser.parse_args()
    run = args.run or latest_run(project)
    row, sources = verified_inputs(run, args.query_id, args.budget)
    print(f"Input ready: {row['drug']} / {row['reaction']}, {len(sources)} source-verified passages.", flush=True)
    if not args.local_only:
        runtime = json.loads((run / "aws_runtime.json").read_text(encoding="utf-8"))
        account = aws(["sts","get-caller-identity","--region","us-east-1"])["Account"]
        dest = urlsplit(runtime["s3_output"])
        if (account != runtime["aws_account"] or dest.scheme != "s3" or not dest.netloc or
                dest.path.rstrip("/") != f"/d/label-rag/retrieval/{run.name}"):
            raise ValueError("The retrieval run and current AWS account do not match.")
    ensure_weights(args.cache)
    print("Checking retrieved evidence on CPU ...", flush=True)
    answer = check(args.cache, row, sources)
    now = datetime.now(timezone.utc)
    result = {"query_id":row["query_id"],"drug":row["drug"],"reaction":row["reaction"],
              "configuration":row["configuration"],"retrieved_top_k":len(sources),
              "retrieved_chunk_ids":[s["chunk_id"] for s in sources.values()],
              "parent_run":run.name,"time_utc":now.isoformat(),"checker_version":VERSION,
              "model":REPO,"model_revision":REV,"engine":"ONNX Runtime CPU",
              "method":"Digit-constrained generation over eligible retrieved passages; verbatim source citation and templated English explanation.",
              "storage_mode":"local_only" if args.local_only else "aws_account_and_s3", **answer}
    name = now.strftime("%Y%m%dT%H%M%SZ") + "-" + uuid4().hex[:8] + ".json"
    output = run / "label_checker_cpu" / name
    output.parent.mkdir(parents=True, exist_ok=True)
    payload = json.dumps(result, ensure_ascii=False, indent=2)
    output.write_text(payload + "\n", encoding="utf-8")
    print(payload)
    print(f"Saved locally: {output}", flush=True)
    if not args.local_only:
        key = f"d/label-rag/label-checker/{run.name}/{name}"
        try:
            aws(["s3api","put-object","--bucket",dest.netloc,"--key",key,"--body",str(output),
                 "--expected-bucket-owner",account,"--region","us-east-1"])
        except RuntimeError:
            print(f'S3 upload pending. Retry only the upload: aws s3 cp "{output}" "s3://{dest.netloc}/{key}"', file=sys.stderr)
            raise
        print(f"Saved to S3: s3://{dest.netloc}/{key}")


if __name__ == "__main__":
    try:
        main()
    except (ImportError, OSError, ValueError, KeyError, RuntimeError) as error:
        sys.exit(f"CPU label checker: {error}")
