import json
import pandas as pd

df = pd.read_parquet("prepared/escales_completed.parquet").sort_values(["atd", "call_id"]).reset_index(drop=True)
d, n = df["atd"], len(df)
c1 = d.iloc[int(n * 0.6)].normalize()          # same calendar day never split
c2 = d.iloc[int(n * 0.8)].normalize()
df["split"] = "train"
df.loc[d >= c1, "split"] = "validation"
df.loc[d >= c2, "split"] = "test"
df.to_parquet("prepared/escales_split.parquet", index=False)

manifest = {s: {"rows": int(len(g)), "from": str(g["atd"].min()), "to": str(g["atd"].max())}
            for s, g in df.groupby("split")}
json.dump(manifest, open("docs/period_manifest.json", "w"), indent=2)
print(json.dumps(manifest, indent=2))