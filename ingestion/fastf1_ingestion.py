"""
ingestion/fastf1_ingestion.py
Pulls race results from FastF1 for 2022 and 2023 seasons.

FIX: Ergast API shut down in 2024 — Position and Points no longer come from
     session.results. Instead we derive finishing position from lap timing:
     the driver who completed the most laps wins; ties broken by last lap time.
     Points are assigned using the standard F1 points system (P1=25 ... P10=1).
"""

import fastf1
import os
import pandas as pd

os.makedirs("cache", exist_ok=True)
os.makedirs("data/raw", exist_ok=True)
fastf1.Cache.enable_cache("cache")

# Standard F1 points: P1-P10
F1_POINTS = {1:25, 2:18, 3:15, 4:12, 5:10, 6:8, 7:6, 8:4, 9:2, 10:1}

all_data = []

for year in [2022, 2023]:
    for round_no in range(1, 6):
        try:
            print(f"Loading {year} Round {round_no} ...")
            session = fastf1.get_session(year, round_no, "R")
            session.load()

            # base driver info from session.results
            results = session.results[
                ["DriverNumber", "FullName", "TeamName"]
            ].copy()
            results.rename(columns={"TeamName": "Constructor"}, inplace=True)

            # derive finishing position from laps since Ergast is gone
            laps = session.laps[["DriverNumber", "LapNumber", "LapTime"]].copy()
            laps["DriverNumber"] = laps["DriverNumber"].astype(str)
            results["DriverNumber"] = results["DriverNumber"].astype(str)

            # count total laps completed per driver
            lap_counts = (
                laps.groupby("DriverNumber")
                .agg(
                    TotalLaps=("LapNumber", "max"),
                    LastLapTime=("LapTime", "last")
                )
                .reset_index()
            )

            # convert last lap time to seconds for sorting
            lap_counts["LastLapSec"] = lap_counts["LastLapTime"].dt.total_seconds()

            # sort: most laps first, then fastest last lap for ties
            lap_counts = lap_counts.sort_values(
                ["TotalLaps", "LastLapSec"],
                ascending=[False, True]
            ).reset_index(drop=True)

            lap_counts["Position"] = lap_counts.index + 1
            lap_counts["Points"] = lap_counts["Position"].map(F1_POINTS).fillna(0).astype(int)

            # merge back onto driver info
            df = results.merge(
                lap_counts[["DriverNumber", "Position", "Points", "TotalLaps"]],
                on="DriverNumber",
                how="left"
            )
            df["Season"] = year
            df["Round"]  = round_no

            print(f"  {len(df)} drivers | leader: {df.iloc[0]['FullName']} "
                  f"({int(df.iloc[0]['TotalLaps'])} laps)")
            all_data.append(df)

        except Exception as e:
            print(f"  Skipping {year} R{round_no}: {e}")

if not all_data:
    raise RuntimeError("No data collected.")

final_df = pd.concat(all_data, ignore_index=True)
final_df["Position"] = final_df["Position"].astype("Int64")

out_path = "data/raw/f1_results_2022_2023.csv"
final_df.to_csv(out_path, index=False)
print(f"\nSaved {len(final_df)} rows -> {out_path}")
print(final_df[["FullName","Constructor","Position","Points","Season","Round"]].head(10).to_string())
