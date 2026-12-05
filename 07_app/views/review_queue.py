"""Run with python -m streamlit run review_queue.py. See README for data paths."""
from datetime import datetime
from html import escape
import json
import os
from pathlib import Path
from urllib.parse import urlsplit

import streamlit as st


DATA = Path(__file__).resolve().parents[1] / "data"
BUDGETS = {"minilm_input_128": 128, "minilm_input_224": 224}
SECTIONS = {
    "adverse_reactions": "Adverse Reactions",
    "adverse_reactions_table": "Adverse Reactions · Table",
    "boxed_warning": "Boxed Warning",
    "warnings_and_cautions": "Warnings and Precautions",
}
PAGE_STYLE = """
<style>
.st-key-workspace_name p {font-weight:700; color:#12756f; letter-spacing:.02em}
.st-key-view_header h1 {letter-spacing:-.04em; padding-bottom:.2rem}
blockquote.label-quote {border-left:3px solid #28928b; margin:.5rem 0 .9rem;
 padding:.7rem 1rem; line-height:1.6; background:rgba(32,144,132,.075); overflow-wrap:anywhere}
[data-testid="stSidebar"] {border-right:1px solid rgba(126,145,145,.28)}
</style>
"""


def read_rows(path):
    with path.open(encoding="utf-8-sig") as stream:
        return [json.loads(line) for line in stream if line.strip()]


def fda_url(doc):
    url = doc["source_api_url"]
    parts = urlsplit(url)
    if parts.scheme != "https" or parts.netloc != "api.fda.gov" or parts.path != "/drug/label.json":
        raise ValueError("The source label is missing its openFDA record link.")
    return url


@st.cache_data(show_spinner=False, max_entries=4)
def load_data(answers_path, answers_stamp, labels_path, labels_stamp):
    # Timestamps in the cache key allow an updated export to appear on the next rerun.
    labels = {doc["label_id"]: doc for doc in read_rows(labels_path)}
    signals = {}
    for row in read_rows(answers_path):
        key = row["query_id"]
        config = row["configuration"]
        if config not in BUDGETS:
            raise ValueError(f"Unknown configuration for {key}.")
        identity = tuple(row[f] for f in ("drug", "reaction", "year", "quarter", "signal_rank"))
        signal = signals.setdefault(key, {"identity": identity, "answers": {}})
        if identity != signal["identity"] or config in signal["answers"]:
            raise ValueError(f"Conflicting or duplicate results for {key}.")
        status = row["label_status"]
        cite = row["citation"]
        if status == "labeled":
            doc = labels[cite["label_id"]]
            if (not row["citation_text_verified"] or doc["drug"] != row["drug"]
                    or doc["label_version"] != cite["label_version"] or doc["effective_time"] != cite["effective_date"]
                    or fda_url(doc) != cite["source_url"] or not cite["quote"]
                    or cite["quote"] not in doc["sections"].get(cite["section"], "")):
                raise ValueError(f"Could not verify the citation against its source for {key}.")
        elif status != "uncertain" or cite is not None:
            raise ValueError(f"Unexpected checker output for {key}.")
        signal["answers"][config] = row
    if not signals or any(set(s["answers"]) != set(BUDGETS) for s in signals.values()):
        raise ValueError("The batch needs one answer per question for each of the two chunk sizes.")
    return signals, labels


def different(signal):
    return len({r["label_status"] for r in signal["answers"].values()}) > 1


def effective_date(value):
    return datetime.strptime(value, "%Y%m%d").date().isoformat()


def render_answer(row, labels):
    budget = BUDGETS[row["configuration"]]
    with st.container(border=True):
        st.subheader(f"{budget}-token chunks")
        if row["label_status"] == "uncertain":
            st.badge("Uncertain", color="orange")
            st.write("The checker could not establish this event from the retrieved passages.")
            if row.get("generation_ran") is False:
                st.caption("No passage passed the checker's term and context filters.")
            return
        st.badge("Labeled", color="green")
        cite = row["citation"]
        doc = labels[cite["label_id"]]
        section = cite["section"]
        st.markdown(f"**{SECTIONS.get(section, section.replace('_', ' ').title())}**")
        quote = cite["quote"]
        st.markdown(f'<blockquote class="label-quote">{escape(quote)}</blockquote>', unsafe_allow_html=True)
        st.caption(f"{doc['scope_brand']} · v{doc['label_version']} · effective {effective_date(doc['effective_time'])}")
        st.markdown(f"[Open exact FDA label record ↗]({fda_url(doc)})")
        with st.expander("Read surrounding text"):
            text = doc["sections"][section]
            start = text.index(quote)
            end = start + len(quote)
            left = text[max(0, start-350):start]
            right = text[end:end+350]
            context = ("…" if start > 350 else "") + escape(left)
            context += "<strong>" + escape(quote) + "</strong>" + escape(right)
            context += "…" if end+350 < len(text) else ""
            st.markdown("<p>" + context + "</p>", unsafe_allow_html=True)
            st.caption(f"Retrieved passage {cite['retrieved_rank']} · {doc['formulation']}")
            st.text(f"Label ID  {doc['label_id']}")


def main():
    st.set_page_config(page_title="Label review queue · Pfizer Signal Desk", layout="wide")
    st.markdown(PAGE_STYLE, unsafe_allow_html=True)
    answers_path = Path(os.environ.get("FAERS_ANSWERS_FILE", DATA / "answers.jsonl"))
    labels_path = Path(os.environ.get("FAERS_LABELS_FILE", DATA / "source_labels.jsonl"))
    try:
        signals, labels = load_data(answers_path, answers_path.stat().st_mtime_ns,
                                    labels_path, labels_path.stat().st_mtime_ns)
    except (OSError, TypeError, ValueError, KeyError) as error:
        st.error(f"Could not open the label review queue. {error}")
        st.stop()

    disagreements = sum(different(s) for s in signals.values())
    with st.sidebar:
        with st.container(key="workspace_name"):
            st.write("Pfizer Signal Desk")
        st.header("Review filters")
        diff_only = st.checkbox(f"Only differing results ({disagreements})")
        visible = {k:s for k,s in signals.items() if not diff_only or different(s)}
        if not visible:
            st.info("Both configurations agree on every signal in this batch.")
            st.stop()
        drug = st.selectbox("Drug", sorted({s["identity"][0] for s in visible.values()}))
        ids = sorted((k for k,s in visible.items() if s["identity"][0] == drug),
                     key=lambda k: (visible[k]["identity"][2:4], visible[k]["identity"][4], k))
        def signal_name(key):
            _, reaction, year, quarter, _ = visible[key]["identity"]
            return f"{reaction} · {year} {quarter}"
        selected = st.selectbox("Reaction and quarter", ids, format_func=signal_name)
    signal = signals[selected]
    drug, reaction, year, quarter, rank = signal["identity"]
    with st.container(key="view_header"):
        st.title("Label review queue")
        st.caption(f"{len(signals)} signals · {len({s['identity'][0] for s in signals.values()})} drugs"
                   f" · {disagreements} signals with differing results")
    st.divider()
    st.header(f"{drug.title()} / {reaction}")
    st.caption(f"{year} {quarter} · Signal rank {rank} within drug · Awaiting human review")
    if different(signal):
        st.badge("Configurations disagree", color="orange")
    for col, config in zip(st.columns(2), BUDGETS):
        with col:
            render_answer(signal["answers"][config], labels)
    st.caption("Labeled means the checker selected a supporting passage. Uncertain means the retrieved evidence was insufficient.")
    with st.expander("Product labels for manual review"):
        for doc in labels.values():
            if doc["drug"] == drug:
                title = f"{doc['scope_brand']} · {doc['formulation']} · v{doc['label_version']}"
                st.markdown(f"[{title} ↗]({fda_url(doc)}) · effective {effective_date(doc['effective_time'])}")


if __name__ == "__main__":
    main()
