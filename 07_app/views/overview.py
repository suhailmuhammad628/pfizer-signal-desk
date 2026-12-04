# overview.py
# Purpose: Overview page: reporting volume, the latest signals for the 5 Pfizer drugs,
#          and how the study drugs compare, FAERS 2016-2025
# Input:   small CSVs in 07_app/data/overview/, saved from the warehouse queries
#          (03_warehouse/results, Q1, Q2, Q3, Q5, Q6)
# Run:     python -m streamlit run streamlit_app.py   (from 07_app/, then open Overview)

from pathlib import Path

import altair as alt
import pandas as pd
import streamlit as st

DATA = Path(__file__).resolve().parents[1] / "data" / "overview"

volume = pd.read_csv(DATA / "reports_per_year.csv")
pfizer_top = pd.read_csv(DATA / "pfizer_top_signals.csv")
anticoag = pd.read_csv(DATA / "anticoagulant_gi_bleeding.csv")
new_signals = pd.read_csv(DATA / "new_signals_2025q4.csv")
seriousness = pd.read_csv(DATA / "seriousness_by_drug.csv")

st.title("Overview")
st.caption("FAERS reports received 2016–2025 · 15 study drugs: 5 Pfizer products and 10 same-class competitors")

# 1. headline numbers, added up from the saved query results
cols = st.columns(2)
cols[0].metric("Reports scored, 2016–2025", f"{volume['reports_all'].sum():,}")
cols[1].metric("Reports on the 15 study drugs", f"{volume['reports_15_drugs'].sum():,}")
cols = st.columns(2)
cols[0].metric("Signals with 5+ reports, 2025 Q4", f"{new_signals['signals_2025q4'].sum():,}")
cols[1].metric("Of these, not flagged in 2025 Q3", f"{new_signals['new_vs_2025q3'].sum():,}")

# 2. reporting volume per year
st.subheader("Reports per year")
trend = pd.DataFrame({
    "Year": volume["year"].astype(str),   # text, so the axis shows 2016 rather than 2,016
    "15 study drugs": volume["reports_15_drugs"],
    "5 Pfizer drugs": volume["reports_pfizer"],
})
st.line_chart(trend, x="Year", y=["15 study drugs", "5 Pfizer drugs"])
peak = volume.loc[volume["reports_15_drugs"].idxmax()]
st.caption(f"Reports on the study drugs peaked in {int(peak['year'])} ({int(peak['reports_15_drugs']):,}). "
           f"All FAERS reports ranged from {volume['reports_all'].min():,} to {volume['reports_all'].max():,} a year.")

# 3. latest signals for the Pfizer drugs
st.subheader("Top signals for the Pfizer drugs, 2025 Q4")
st.dataframe(pfizer_top, hide_index=True, width="stretch", column_config={
    "drug": "Drug",
    "brand": "Brand",
    "rank": "Rank",
    "reaction": "Reaction",
    "a": "Reports",
    "prr": "PRR",
    "ror_lower": "ROR lower 95% CI",
})
st.caption("Ranked within each drug by number of reports. Label Review shows whether each signal is on the FDA label.")

# 4. competitor view: the four anticoagulants and GI haemorrhage
st.subheader("Anticoagulants and GI haemorrhage, 2016–2025")
# altair lets the drug names on the x-axis stay horizontal (labelAngle=0)
gi_chart = alt.Chart(anticoag).mark_bar().encode(
    x=alt.X("drug:N", title="Drug", axis=alt.Axis(labelAngle=0)),
    y=alt.Y("median_ror:Q", title="Median ROR"),
)
st.altair_chart(gi_chart)
st.dataframe(anticoag, hide_index=True, width="stretch", column_config={
    "drug": "Drug",
    "quarters_with_reports": "Quarters with reports",
    "quarters_flagged": "Quarters flagged",
    "reports": st.column_config.NumberColumn("Reports", format="localized"),
    "median_ror": "Median ROR",
})
st.caption("ROR compares how often GI haemorrhage appears in a drug's reports with all other drugs' reports. "
           "It describes reporting patterns, not bleeding risk.")

# 5. seriousness and new signals per study drug
st.subheader("Seriousness by drug, 2016–2025")
serious = pd.DataFrame({
    "Drug": seriousness["drug"],
    "Reports": seriousness["reports"],
    "Serious (%)": seriousness["serious_share"] * 100,
    "Death (%)": seriousness["death_share"] * 100,
    "Hospitalization (%)": seriousness["hospitalization_share"] * 100,
})
st.dataframe(serious, hide_index=True, width="stretch", column_config={
    "Reports": st.column_config.NumberColumn(format="localized"),
    "Serious (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
    "Death (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
    "Hospitalization (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
})
st.caption("Death and hospitalization are the most severe outcome on each report. "
           "A high share can reflect a severely ill patient population rather than the drug.")

st.subheader("New signals in 2025 Q4, by drug")
st.dataframe(new_signals, hide_index=True, width="stretch", column_config={
    "drug": "Drug",
    "signals_2025q4": "Signals in 2025 Q4 (5+ reports)",
    "new_vs_2025q3": "Not flagged in 2025 Q3",
})

st.divider()
st.caption("FAERS is a spontaneous reporting system with no count of treated patients. "
           "These figures describe reporting, not incidence or causation.")