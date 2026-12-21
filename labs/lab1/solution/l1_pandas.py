"""L1, pandas: trips and average fare by borough and pickup hour."""
import pandas as pd

import use_starter  # noqa: F401  (puts ../starter on sys.path)
from common import COLUMNS, ZONES, date_range, files


def load(n):
    # pandas reads eagerly: without columns= it would load all ~19 columns
    parts = [
        pd.read_parquet(p, columns=COLUMNS).astype(
            {"PULocationID": "int32", "fare_amount": "float64", "trip_distance": "float64"}
        )
        for p in files(n)
    ]
    return pd.concat(parts, ignore_index=True)


def zones():
    # keep_default_na=False: otherwise the string "N/A" in the Borough column becomes a missing value
    return pd.read_csv(ZONES, keep_default_na=False)[["LocationID", "Borough"]]


def compute(df, zones_df, start, end):
    pickup = df["tpep_pickup_datetime"]
    df = df[(df["fare_amount"] > 0) & (df["trip_distance"] > 0) & (pickup >= start) & (pickup < end)]
    df = df.merge(zones_df, left_on="PULocationID", right_on="LocationID")
    result = (
        df.assign(hour=df["tpep_pickup_datetime"].dt.hour)
        .groupby(["Borough", "hour"], as_index=False)
        .agg(trips=("fare_amount", "size"), avg_fare=("fare_amount", "mean"))
    )
    return result.sort_values(["Borough", "hour"], ignore_index=True)


def query(n):
    start, end = date_range(n)
    return compute(load(n), zones(), start, end)
