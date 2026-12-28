import json
from pathlib import Path
import pandas as pd
import streamlit as st

st.set_page_config(page_title="NYC TLC Big Data Lakehouse", layout="wide")
st.title("NYC TLC Urban Mobility — Lakehouse & Demand Forecast")

GOLD_CANDIDATES = [
    Path("/tmp/lakehouse_stage/gold/hourly_borough_kpis"),
    Path("lakehouse/gold/hourly_borough_kpis"),
]
METRICS_CANDIDATES = [
    Path("ml/metrics.json"),
    Path("/tmp/lakehouse/metrics.json"),
]
QUALITY_CANDIDATES = [
    Path("reports/quality_report.json"),
    Path("/tmp/lakehouse/quality_report.json"),
]


def first_existing(paths):
    for p in paths:
        if p.exists():
            return p
    return None


gold_path = first_existing(GOLD_CANDIDATES)
if gold_path is None:
    st.error("Gold Parquet directory not found. Run transform_lakehouse.py and stage to /tmp/lakehouse_stage/gold.")
    st.stop()

df = pd.read_parquet(gold_path)
df["pickup_hour"] = pd.to_datetime(df["pickup_hour"])

boroughs = sorted(df["pickup_borough"].dropna().unique().tolist())
selected_boroughs = st.sidebar.multiselect("Boroughs", boroughs, default=boroughs)
filtered = df[df["pickup_borough"].isin(selected_boroughs)] if selected_boroughs else df

c1, c2, c3 = st.columns(3)
c1.metric("Total Trips (Gold)", f"{int(filtered['trip_count'].sum()):,}")
c2.metric("Borough-Hours", f"{len(filtered):,}")
if "avg_fare" in filtered.columns:
    c3.metric("Mean Avg Fare", f"${filtered['avg_fare'].mean():.2f}")

st.subheader("Hourly Trip Demand by Borough")
pivot = filtered.pivot_table(index="pickup_hour", columns="pickup_borough", values="trip_count", aggfunc="sum").fillna(0)
st.line_chart(pivot)

st.subheader("Gold KPI Rows")
st.dataframe(filtered.sort_values(["pickup_hour", "pickup_borough"]), use_container_width=True)

col_ml, col_dq = st.columns(2)
with col_ml:
    st.subheader("MLlib Demand Forecast Metrics")
    m_path = first_existing(METRICS_CANDIDATES)
    if m_path:
        st.json(json.loads(m_path.read_text(encoding="utf-8")))
    else:
        st.info("ml/metrics.json not found yet.")

with col_dq:
    st.subheader("Data Quality Gate Report")
    q_path = first_existing(QUALITY_CANDIDATES)
    if q_path:
        st.json(json.loads(q_path.read_text(encoding="utf-8")))
    else:
        st.info("reports/quality_report.json not found yet.")
