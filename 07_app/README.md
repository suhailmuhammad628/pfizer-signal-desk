# Pfizer Signal Desk app

Run `streamlit_app.py` to open the shared navigation. Label Review loads the bundled 2025 Q4 snapshot with 56 checker results for 28 signals and opens by default.

## Run locally

Open a terminal in `07_app/` and use Python 3.12 or 3.13.

```bash
python -m pip install -r requirements.txt
python -m streamlit run streamlit_app.py
```

Open the address printed by Streamlit in your browser. On Windows, use `py -3` in place of `python` if you use the Python launcher.

## Add team pages

The shared navigation picks up these paths as the page files are added.

| Page | Path |
| --- | --- |
| Overview | `views/overview.py` |
| Signal Explorer | `views/signal_explorer.py` |
| Data Quality | `views/data_quality.py` |
| Label Review | `views/review_queue.py` |

Keep the Data Quality CSVs under `data/quality/`. In `views/data_quality.py`, resolve that directory as `Path(__file__).resolve().parents[1] / "data" / "quality"`.

Use the shared MySQL helper in `db.py` once the connection interface and production configuration are confirmed with Yuan. The bundled Label Review snapshot can run on its own. Review decisions and database-backed pages will use the team's operational database after integration.

## Replace the batch snapshot

The default inputs are `data/answers.jsonl` and `data/source_labels.jsonl`. Set `FAERS_ANSWERS_FILE` and `FAERS_LABELS_FILE` to use a matching pair of files from a different run. Each signal needs one answer for each chunk configuration. The page checks the citation against the source version, section and exact quote.
