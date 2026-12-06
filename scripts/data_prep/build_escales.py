import json
import numpy as np
import pandas as pd

rows, bad = [], 0
for line in open("bronze/live/messages.jsonl", encoding="utf-8"):
    try:
        rows.append(json.loads(json.loads(line)["raw"]))
    except Exception:
        bad += 1
raw = pd.DataFrame(rows)
print("messages in Bronze:", len(raw) + bad, "| unreadable:", bad)
print("unique event_id:", raw["event_id"].nunique())

df = raw.drop_duplicates("event_id").copy()            # one reception per event
for c in ["eta", "etd", "ata", "atd"]:
    df[c] = pd.to_datetime(df[c], errors="coerce", utc=True)
df["crew"] = pd.to_numeric(df["crew"], errors="coerce")
df["passengers"] = pd.to_numeric(df["passengers"], errors="coerce")

df["duration_h"] = (df["atd"] - df["ata"]).dt.total_seconds() / 3600
df["planned_h"] = (df["etd"] - df["eta"]).dt.total_seconds() / 3600
df["stay_ratio"] = np.where(df["planned_h"] > 0, df["duration_h"] / df["planned_h"], np.nan)
df["delay_min"] = (df["ata"] - df["eta"]).dt.total_seconds() / 60          # signed
df["late_min"] = df["delay_min"].clip(lower=0)
df["on_time"] = np.where(df["delay_min"].notna(), (df["delay_min"] <= 15).astype(float), np.nan)

conds = [df[["ata", "atd"]].isna().any(axis=1),
         df[["eta", "etd"]].isna().any(axis=1),
         df["atd"] < df["ata"],
         df["planned_h"] <= 0,
         df["port"].isna()]
reasons = ["missing_actual_time", "missing_planned_time", "departure_before_arrival",
           "planned_stay_not_positive", "unknown_port"]
df["quality_status"] = np.select(conds, reasons, default="ok")

assert df["call_id"].is_unique, "Duplicate port calls!"
df = df.sort_values(["atd", "call_id"]).reset_index(drop=True)
print("one row per port call:", len(df))
print(df["quality_status"].value_counts())
print("ports:", df["port"].nunique(), "| from", df["atd"].min(), "to", df["atd"].max())
df.to_parquet("prepared/escales_completed.parquet", index=False)