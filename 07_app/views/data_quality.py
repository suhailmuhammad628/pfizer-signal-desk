# data_quality.py
# Purpose: Data Quality page: how complete the FAERS reports are and how the pipeline
#          was checked, 2016-2025
# Input:   small CSVs in 07_app/data/quality/, saved from the warehouse queries
#          (03_warehouse/results, Q7-Q10) and the job logs
# Run:     python -m streamlit run streamlit_app.py   (from 07_app/, then open Data Quality)

from pathlib import Path

import pandas as pd
import streamlit as st

DATA = Path(__file__).resolve().parents[1] / "data" / "quality"

checks = pd.read_csv(DATA / "pipeline_checks.csv")
by_year = pd.read_csv(DATA / "completeness_by_year.csv")
reporters = pd.read_csv(DATA / "reporter_mix_by_drug.csv")
patients = pd.read_csv(DATA / "patient_profile_by_drug.csv")
flags = pd.read_csv(DATA / "signal_share_by_year.csv")

st.title("Data quality")
st.caption("FAERS reports received 2016–2025. Every number comes from a saved warehouse query or job log.")

# 1. pipeline checks: the first four as headline numbers, all of them in the table
st.subheader("Pipeline checks")
cols = st.columns(4)
for i in range(4):
    cols[i].metric(checks.loc[i, "check"], checks.loc[i, "value"])
st.dataframe(checks, hide_index=True, width="stretch")

# 2. missing fields by year (shares shown as percentages)
st.subheader("Missing fields by year")
trend = pd.DataFrame({
    "Year": by_year["year"].astype(str),   # text, so the axis shows 2016 rather than 2,016
    "Age missing (%)": by_year["age_missing"] * 100,
    "Sex unknown (%)": by_year["sex_unknown"] * 100,
    "Consumer reports (%)": by_year["consumer_share"] * 100,
})
st.line_chart(trend, x="Year", y=["Age missing (%)", "Sex unknown (%)", "Consumer reports (%)"])
first = by_year.iloc[0]
last = by_year.iloc[-1]
st.caption(f"Age is missing in {by_year['age_missing'].min():.0%}–{by_year['age_missing'].max():.0%} "
           f"of reports each year. Unknown sex rose from {first['sex_unknown']:.1%} in {int(first['year'])} "
           f"to {last['sex_unknown']:.1%} in {int(last['year'])}.")

# 3. who reports each study drug
st.subheader("Who reports each study drug")
mix = pd.DataFrame({
    "Drug": reporters["drug"],
    "Reports": reporters["reports"],
    "Consumer (%)": reporters["consumer_share"] * 100,
    "Health professional (%)": reporters["professional_share"] * 100,
}).sort_values("Consumer (%)", ascending=False)
st.dataframe(mix, hide_index=True, width="stretch", column_config={
    "Reports": st.column_config.NumberColumn(format="localized"),
    "Consumer (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
    "Health professional (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
})

# 4. patient profile and missing age per study drug
st.subheader("Patient profile by drug")
profile = pd.DataFrame({
    "Drug": patients["drug"],
    "Reports": patients["reports"],
    "Age 65+ (%)": patients["share_65_plus"] * 100,
    "Female (%)": patients["female_share"] * 100,
    "Age missing (%)": patients["age_missing_share"] * 100,
})
st.dataframe(profile, hide_index=True, width="stretch", column_config={
    "Reports": st.column_config.NumberColumn(format="localized"),
    "Age 65+ (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
    "Female (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
    "Age missing (%)": st.column_config.ProgressColumn(min_value=0, max_value=100, format="%.0f%%"),
})
st.caption("Age 65+ and female shares use only reports where age or sex is known. As a sense check, "
           "the prostate-cancer drugs are almost all male and the breast-cancer drugs almost all female.")

# 5. how often the screening flag fires
st.subheader("Share of drug-reaction pairs meeting the Evans screen")
flag_trend = pd.DataFrame({
    "Year": flags["year"].astype(str),
    "Flagged (%)": flags["flagged_share"] * 100,
})
st.line_chart(flag_trend, x="Year", y="Flagged (%)")
st.caption(f"The share rose from {flags['flagged_share'].iloc[0]:.1%} to {flags['flagged_share'].iloc[-1]:.1%}, "
           "so the flag only screens. Reviewers work from the ranked top-signal list.")

st.divider()
st.caption("FAERS is a spontaneous reporting system with no count of treated patients. "
           "These figures describe reporting, not incidence or causation.")