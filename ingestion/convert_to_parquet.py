"""
ingestion/convert_to_parquet.py
Converts the raw CSV produced by fastf1_ingestion.py into Parquet.

FIX: original read from "data/f1_results_2022_2023.csv" (missing /raw/ subfolder).
     Now reads from "data/raw/f1_results_2022_2023.csv".
FIX: Position and Points come in as float from FastF1 — cast to correct types.
"""

import pandas as pd
import os

RAW_CSV = "data/raw/f1_results_2022_2023.csv"
OUT_PARQUET = "data/parquet/f1_results.parquet"

os.makedirs("data/parquet", exist_ok=True)

df = pd.read_csv(RAW_CSV)

# ── type fixes ─────────────────────────────────────────────────────────────────
df["Position"] = pd.to_numeric(df["Position"], errors="coerce").astype("Int64")
df["Points"]   = pd.to_numeric(df["Points"],   errors="coerce").fillna(0.0)
df["Season"]   = df["Season"].astype(int)
df["Round"]    = df["Round"].astype(int)

print(f"Shape: {df.shape}")
print(df.dtypes)
print(df.head())

df.to_parquet(OUT_PARQUET, index=False)
print(f"\nSaved Parquet → {OUT_PARQUET}")
