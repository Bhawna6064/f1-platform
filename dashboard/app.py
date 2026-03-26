"""
dashboard/app.py
Streamlit analytics dashboard — reads Gold layer Parquet files.

Run:  streamlit run dashboard/app.py
"""

import streamlit as st
import pandas as pd
import os

st.set_page_config(page_title="F1 Analytics", page_icon="🏎️", layout="wide")
st.title("🏎️ F1 Distributed Data Platform — Dashboard")

GOLD_DRV = "data/parquet/gold"
GOLD_CON = "data/parquet/gold_constructors"
SILVER   = "data/parquet/silver"


def load(path: str) -> pd.DataFrame | None:
    if not os.path.exists(path):
        return None
    return pd.read_parquet(path)


# ── Season champions ───────────────────────────────────────────────────────────
st.header("🏆 Season Champions")
gold_drv = load(GOLD_DRV)
if gold_drv is not None:
    champions = gold_drv[gold_drv["rank"] == 1][["Season", "FullName", "Total_Points"]]
    st.dataframe(champions.sort_values("Season"), use_container_width=True)
else:
    st.info("Run `spark_partitioned.py` to generate Gold layer data.")

# ── Top 3 per season ───────────────────────────────────────────────────────────
st.header("🥇 Top 3 Drivers per Season")
if gold_drv is not None:
    seasons = sorted(gold_drv["Season"].unique(), reverse=True)
    selected = st.selectbox("Select Season", seasons)
    top3 = gold_drv[gold_drv["Season"] == selected].sort_values("rank")
    st.dataframe(top3[["rank", "FullName", "Constructor", "Total_Points", "Races_Entered"]],
                 use_container_width=True)

# ── Constructor champions ──────────────────────────────────────────────────────
st.header("🏗️ Constructor Champions")
gold_con = load(GOLD_CON)
if gold_con is not None:
    st.dataframe(
        gold_con[["Season", "Constructor", "Total_Points"]].sort_values("Season"),
        use_container_width=True,
    )

# ── Points distribution chart ─────────────────────────────────────────────────
st.header("📊 Points Distribution")
silver = load(SILVER)
if silver is not None:
    chart_data = silver.groupby("FullName")["Total_Points"].sum().sort_values(ascending=False).head(10)
    st.bar_chart(chart_data)

st.caption("Data sourced from FastF1 API · Processed by Apache Spark · Tracked via MLflow")
