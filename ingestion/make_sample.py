
import pandas as pd

df = pd.read_parquet("data/yellow_tripdata_2025-01.parquet")
print("NbRows:", len(df))
print("Columns:", list(df.columns))
print("nbColumns :",len(df.columns))
print(df.head(5))

df.head(20000).to_parquet("data/sample_yellow_taxi.parquet", index=False)
print("Saved data/sample_yellow_taxi.parquet")
