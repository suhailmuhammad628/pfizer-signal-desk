# signal_explorer.py
# Purpose: Signal Explorer page: pick a study drug, browse the reactions reported for it
#          in 2025 Q4 with their signal statistics, then compare one reaction across
#          the drugs in the same class
# Input:   07_app/data/explorer/current_signals.csv, exported from the gold table
#          mart_current_signals (03_warehouse/export_explorer_csv.py)
# Run:     python -m streamlit run streamlit_app.py   (from 07_app/, then open Signal Explorer)

from pathlib import Path

import pandas as pd
import streamlit as st

DATA = Path(__file__).resolve().parents[1] / "data" / "explorer"

signals = pd.read_csv(DATA / "current_signals.csv")
signals["label"] = signals["drug"] + " (" + signals["brand"] + ")"

st.title("Signal Explorer")
st.caption("FAERS reports received in 2025 Q4 · every reaction reported for the 15 study drugs, "
           "with PRR, ROR (95% CI) and chi-square")

# 1. pick a drug class, then a drug in that class (the Pfizer drug is listed first)
classes = sorted(signals["drug_class"].unique())
drug_class = st.selectbox("Drug class", classes)

in_class = signals[signals["drug_class"] == drug_class]
drugs = in_class.sort_values(["is_pfizer", "drug"], ascending=[False, True])["label"].unique()
label = st.selectbox("Drug", drugs)
drug_rows = in_class[in_class["label"] == label]

# 2. filters
cols = st.columns(2)
only_signals = cols[0].checkbox("Only show signals (Evans criteria)", value=True)
min_reports = cols[1].slider("Minimum number of reports", 1, 50, 3)

shown = drug_rows[drug_rows["a"] >= min_reports]
if only_signals:
    shown = shown[shown["is_signal"]]
# rank by number of reports, then by ROR lower bound (same rule as the top-signal list)
shown = shown.sort_values(["a", "ror_lower"], ascending=[False, False])

# 3. headline numbers for this drug
cols = st.columns(3)
cols[0].metric("Reactions reported", f"{len(drug_rows):,}")
cols[1].metric("Meeting Evans criteria", f"{drug_rows['is_signal'].sum():,}")
cols[2].metric("Shown with these filters", f"{len(shown):,}")

# 4. reaction table for the chosen drug
st.subheader(f"Reactions for {label}, 2025 Q4")
if len(shown) == 0:
    st.info("No reactions match these filters. Lower the minimum number of reports or untick the signal filter.")
    st.stop()

st.dataframe(shown[["reaction", "a", "prr", "ror", "ror_lower", "ror_upper", "chi2", "is_signal"]],
             hide_index=True, width="stretch", column_config={
    "reaction": "Reaction",
    "a": "Reports",
    "prr": st.column_config.NumberColumn("PRR", format="%.2f"),
    "ror": st.column_config.NumberColumn("ROR", format="%.2f"),
    "ror_lower": st.column_config.NumberColumn("ROR lower 95% CI", format="%.2f"),
    "ror_upper": st.column_config.NumberColumn("ROR upper 95% CI", format="%.2f"),
    "chi2": st.column_config.NumberColumn("Chi-square", format="%.1f"),
    "is_signal": "Signal",
})
st.caption("Reports = reports that list this drug as suspect and this reaction. "
           "Signal = Evans criteria: at least 3 reports, PRR at least 2 and chi-square at least 4. "
           "This list is not filtered for non-medical terms (e.g. off label use) or symptoms of the treated disease.")

# 5. compare one reaction across the drugs in the same class
st.subheader("Compare with the same class")
reaction = st.selectbox("Reaction", shown["reaction"].tolist())
same = in_class[in_class["reaction"] == reaction].sort_values("ror", ascending=False)
compare = pd.DataFrame({
    "Drug": same["label"],
    "Reports": same["a"],
    "ROR": same["ror"],
    "ROR lower 95% CI": same["ror_lower"],
    "ROR upper 95% CI": same["ror_upper"],
    "Signal": same["is_signal"],
})
st.bar_chart(compare, x="Drug", y="ROR", horizontal=True, height=220)
st.dataframe(compare, hide_index=True, width="stretch", column_config={
    "ROR": st.column_config.NumberColumn(format="%.2f"),
    "ROR lower 95% CI": st.column_config.NumberColumn(format="%.2f"),
    "ROR upper 95% CI": st.column_config.NumberColumn(format="%.2f"),
})
st.caption("Drugs in this class with no report of this reaction in 2025 Q4 are not listed. "
           "A higher ROR means the reaction is reported more often with this drug than with all other drugs; "
           "it is not a comparison of risk.")

st.divider()
st.caption("FAERS is a spontaneous reporting system with no count of treated patients. "
           "These figures describe reporting, not incidence or causation.")
