"""Import the two RAG configurations into Mongo and consensus candidates into MySQL.
Default dry run. --apply writes only after validation. Human review stays pending.
"""
import argparse
from collections import Counter, defaultdict
import hashlib
import json
import os
from getpass import getpass
from pathlib import Path

CONFIGS = {"minilm_input_128", "minilm_input_224"}
RUN = "20261203T195329Z-0a13ae9c"
CHECKER = "qwen-cited-choice-v1"

def norm(value):
    return " ".join(str(value).strip().casefold().split())

def read_rows(path):
    with path.open(encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]

def index_rows(rows, name):
    out = {}
    for row in rows:
        key = (row["query_id"], row["configuration"])
        if key in out:
            raise ValueError(f"Duplicate {name} key: {key}")
        out[key] = row
    return out

def plan(answers, retrieval, summary, signals, labels):
    aidx = index_rows(answers, "answer")
    ridx = index_rows(retrieval, "retrieval")
    if set(aidx) != set(ridx):
        raise ValueError("Answer/retrieval query/config keys differ")
    grouped = defaultdict(list)
    for key, a in aidx.items():
        if a["parent_run"] != RUN or a["checker_version"] != CHECKER:
            raise ValueError(f"Unexpected source run/checker: {key}")
        if a["configuration"] not in CONFIGS or a["label_status"] not in {"labeled", "uncertain"}:
            raise ValueError(f"Unexpected configuration/status: {key}")
        grouped[key[0]].append(a)
    if len(answers) != summary["answers"] or len(grouped) != summary["questions"] or summary["parent_run"] != RUN:
        raise ValueError("Batch counts or run do not reconcile")
    for conf in CONFIGS:
        actual = Counter(a["label_status"] for a in answers if a["configuration"] == conf)
        if dict(actual) != summary["by_configuration"][conf]:
            raise ValueError(f"Batch summary mismatch for {conf}")
    aliases = defaultdict(set)
    for s in signals:
        for field in ("brand_name", "generic_name"):
            aliases[norm(s[field])].add(s["product_id"])
    for l in labels:
        for field in ("drug", "generic_name", "scope_brand", "match_term"):
            if l.get(field):
                aliases[norm(l[field])].add(l["mysql_product_id"])
    signal_index = defaultdict(list)
    for s in signals:
        signal_index[(s["product_id"], norm(s["reaction_pt"]), int(s["year"]), norm(s["quarter"]))].append(s)
    label_index = defaultdict(list)
    for l in labels:
        label_index[(l["mysql_product_id"], l["label_id"])].append(l)
    audits, candidates, issues = [], [], []
    match_counts = Counter()
    for qid, rows in sorted(grouped.items()):
        if {r["configuration"] for r in rows} != CONFIGS or len(rows) != 2:
            raise ValueError(f"Expected two configurations for {qid}")
        a, b = sorted(rows, key=lambda r: r["configuration"])
        def identity(r):
            return (norm(r.get("drug")), norm(r.get("reaction")), r.get("year"), norm(r.get("quarter")))
        if identity(a) != identity(b):
            raise ValueError(f"Different question identity across configurations: {qid}")
        drug, react, year, quarter = identity(a)
        pids = aliases.get(drug, set())
        matches = []
        if len(pids) == 1 and isinstance(year, int) and quarter in {"q1","q2","q3","q4"}:
            matches = signal_index.get((next(iter(pids)), react, year, quarter), [])
        s = matches[0] if len(matches) == 1 else None
        status = None
        label_id = None
        citation_text = None
        reason = ""
        if s is None:
            reason = "no unique exact signal match"
        elif a["label_status"] != b["label_status"]:
            reason = "configurations disagree on classification"
        elif a["label_status"] == "uncertain":
            status = "uncertain"
        else:
            linked = []
            for r in (a, b):
                c = r.get("citation") or {}
                matches_l = label_index.get((s["product_id"], c.get("label_id")), [])
                if (r.get("citation_text_verified") is not True or len(matches_l) != 1
                        or not c.get("quote") or not c.get("section") or not c.get("source_url")
                        or not c.get("chunk_id") or c["chunk_id"] not in r.get("retrieved_chunk_ids", [])):
                    break
                l = matches_l[0]
                if str(c.get("label_version")) != str(l.get("label_version")) or str(c.get("effective_date")) != str(l.get("effective_time")):
                    break
                linked.append(l["mysql_label_id"])
            if len(linked) != 2 or linked[0] != linked[1]:
                reason = "citations not verified against the same loaded label version"
            else:
                status, label_id = "labeled", linked[0]
                citation_text = "\n\n".join(
                    f"{r['configuration']} | {r['citation']['section']} | FDA label {r['citation']['label_id']}\n"
                    f"{r['citation']['quote']}\n{r['citation']['source_url']}"
                    for r in (a,b))
                citation_text = "RAG candidate; human review pending.\n" + citation_text
                if len(citation_text.encode("utf-8")) > 65535:
                    status = None
                    reason = "citation exceeds MySQL TEXT capacity"
        if s:
            match_counts[s["signal_id"]] += 1
        if reason:
            issues.append((qid, a.get("drug"), a.get("reaction"), year, quarter, reason))
        if status is not None:
            candidates.append(dict(qid=qid, signal=s, status=status, label_id=label_id, citation=citation_text))
        for r in (a,b):
            key = (qid, r["configuration"])
            audit_id = hashlib.sha256(f"{RUN}|{CHECKER}|{qid}|{r['configuration']}".encode()).hexdigest()
            audit = dict(r, _id=audit_id, mysql_signal_id=s["signal_id"] if s else None,
                         retrieval=ridx[key], integration_note=reason or "exact signal match; human review pending")
            audits.append(audit)
    final = []
    for c in candidates:
        s = c["signal"]
        if match_counts[s["signal_id"]] != 1:
            issues.append((c["qid"], s["brand_name"], s["reaction_pt"], s["year"], s["quarter"], "multiple questions match one SQL signal"))
            continue
        before = (s["label_status"], s["label_id"], s["label_citation"])
        target = (c["status"], c["label_id"], c["citation"])
        if before == target:
            c["already"] = True
        elif norm(before[0]) in {"pending", "none", ""} and before[1] is None and not before[2]:
            c["already"] = False
        else:
            issues.append((c["qid"], s["brand_name"], s["reaction_pt"], s["year"], s["quarter"], "existing SQL label fields not overwritten"))
            continue
        final.append(c)
    return audits, final, issues

def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--dir", default="~/rag_results")
    ap.add_argument("--apply", action="store_true")
    args = ap.parse_args()
    import mysql.connector
    from pymongo import MongoClient
    from bson import BSON
    base = Path(args.dir).expanduser()
    answers = read_rows(base / "answers.jsonl")
    retrieval = read_rows(base / "retrieval_results.jsonl")
    summary = json.loads((base / "batch_summary.json").read_text())
    sql = mysql.connector.connect(host=os.getenv("MYSQL_HOST","127.0.0.1"), port=int(os.getenv("MYSQL_PORT","13306")),
        user=os.getenv("MYSQL_USER","pfizer_loader"), password=os.getenv("MYSQL_PASSWORD") or getpass("MySQL password: "),
        database="pfizer_safety", connection_timeout=10)
    mongo = None
    cur = sql.cursor(dictionary=True, buffered=True)
    try:
        mongo = MongoClient(host=os.getenv("MONGO_HOST","127.0.0.1"), port=int(os.getenv("MONGO_PORT","27017")),
            username=os.getenv("MONGO_USER","pfizer_app"), password=os.getenv("MONGO_PASSWORD") or getpass("MongoDB password: "),
            authSource="pfizer_safety", serverSelectionTimeoutMS=10000)
        db = mongo["pfizer_safety"]
        mongo.admin.command("ping")
        cur.execute("""SELECT s.signal_id,s.product_id,s.reaction_pt,s.year,s.quarter,
            s.label_status,s.label_id,s.label_citation,p.brand_name,p.generic_name
            FROM `signal` s JOIN product p ON p.product_id=s.product_id""")
        signals = cur.fetchall()
        cur.execute("SELECT label_id,product_id,set_id,effective_date FROM label_version")
        sql_labels = {r["label_id"]:r for r in cur.fetchall()}
        labels = list(db.drug_labels.find({}))
        for l in labels:
            row = sql_labels.get(l.get("mysql_label_id"))
            if not row or row["product_id"] != l.get("mysql_product_id"):
                raise ValueError("Mongo label references missing or inconsistent MySQL version")
            if row["set_id"] != l["label_set_id"] or row["effective_date"].strftime("%Y%m%d") != l["effective_time"]:
                raise ValueError("Mongo label version metadata does not match SQL")
        audits, candidates, issues = plan(answers,retrieval,summary,signals,labels)
        for a in audits:
            if len(BSON.encode(a)) > 16 * 1024 * 1024:
                raise ValueError("Audit document exceeds MongoDB limit")
        coll = db.rag_audit_log
        print("Source answers:", len(answers), "| Retrieval rows:", len(retrieval))
        print("Unique questions:", summary["questions"], "| MySQL signals:", len(signals))
        print("Questions with exact signal match:", len({a["query_id"] for a in audits if a["mysql_signal_id"] is not None}))
        print("MongoDB audit documents planned:", len(audits))
        print("SQL candidate classifications:", dict(Counter(c["status"] for c in candidates)))
        print("Already applied:", sum(c["already"] for c in candidates))
        print("SQL candidates skipped:", len(issues))
        for issue in issues:
            print("SKIP:", *issue, sep=" | ")
        print("Human scoring:", summary.get("human_scoring"), "(not modified)")
        if not args.apply:
            print("DRY RUN PASSED. No database writes.")
            return
        # Persist audit evidence before updating relational candidate fields.
        for a in audits:
            coll.replace_one({"_id":a["_id"]}, a, upsert=True)
        verified_audits = coll.count_documents({"_id":{"$in":[a["_id"] for a in audits]}})
        if verified_audits != len(audits):
            raise RuntimeError("Audit count failed")
        for c in candidates:
            if c["already"]:
                continue
            s = c["signal"]
            cur.execute("""UPDATE `signal` SET label_status=%s,label_id=%s,label_citation=%s
                WHERE signal_id=%s AND label_status <=> %s AND label_id <=> %s AND label_citation <=> %s""",
                (c["status"],c["label_id"],c["citation"],s["signal_id"],s["label_status"],s["label_id"],s["label_citation"]))
            if cur.rowcount != 1:
                raise RuntimeError("Signal changed during import; SQL changes rolled back")
        for c in candidates:
            cur.execute("SELECT label_status,label_id,label_citation FROM `signal` WHERE signal_id=%s",(c["signal"]["signal_id"],))
            r = cur.fetchone()
            if (r["label_status"],r["label_id"],r["label_citation"]) != (c["status"],c["label_id"],c["citation"]):
                raise RuntimeError("SQL verification mismatch")
        sql.commit()
        print("Verified Mongo audit documents:", verified_audits)
        print("Verified SQL candidate classifications:", len(candidates))
        print("LOAD VERIFIED. No human review decisions changed.")
    except Exception:
        sql.rollback()
        print("If --apply was used, audit documents may already exist; rerun safely after resolving the error.")
        raise
    finally:
        cur.close()
        sql.close()
        if mongo is not None:
            mongo.close()

if __name__ == "__main__":
    main()
