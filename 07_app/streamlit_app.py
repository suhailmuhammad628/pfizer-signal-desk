"""Shared entry point for the Pfizer Signal Desk Streamlit app."""
from pathlib import Path

import streamlit as st


APP_DIR = Path(__file__).resolve().parent
TEAM_VIEWS = {
    "views/overview.py": "Overview",
    "views/signal_explorer.py": "Signal Explorer",
    "views/data_quality.py": "Data Quality",
}

st.set_page_config(page_title="Pfizer Signal Desk", layout="wide")
pages = [
    st.Page(path, title=title)
    for path, title in TEAM_VIEWS.items()
    if (APP_DIR / path).is_file()
]
pages.append(st.Page("views/review_queue.py", title="Label Review", default=True))
st.navigation(pages).run()
