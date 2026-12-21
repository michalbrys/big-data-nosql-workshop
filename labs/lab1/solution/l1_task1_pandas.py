"""Task 1: explore one month in pandas (schema, memory, anomalies, tips, estimate for the full year)."""
import pandas as pd

import use_starter  # noqa: F401  (puts ../starter on sys.path)
from common import DATA

df = pd.read_parquet(DATA / "yellow_tripdata_2024-04.parquet")
df.info(memory_usage="deep")

start, end = pd.Timestamp("2024-04-01"), pd.Timestamp("2024-05-01")
pickup, dropoff = df["tpep_pickup_datetime"], df["tpep_dropoff_datetime"]
anomalies = {
    "negative fare": int((df["fare_amount"] < 0).sum()),
    "zero distance": int((df["trip_distance"] == 0).sum()),
    "pickup outside April": int(((pickup < start) | (pickup >= end)).sum()),
    "dropoff before pickup": int((dropoff < pickup).sum()),
}
print(anomalies)
print(df.groupby("payment_type")["tip_amount"].agg(["count", "mean"]).round(2))

rows_per_year = 42_347_251  # estimate from TLC Industry Indicators, Apr 2024 – Mar 2025
bytes_per_row = df.memory_usage(deep=True).sum() / len(df)
print(f"full year in pandas: approx. {rows_per_year * bytes_per_row / 1e9:.1f} GB")
