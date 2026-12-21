"""L1, Polars (lazy mode): trips and average fare by borough and pickup hour."""
import polars as pl

import use_starter  # noqa: F401  (puts ../starter on sys.path)
from common import ZONES, date_range, files


def query(n):
    start, end = date_range(n)
    # casting makes the types uniform across files, so concat does not fail
    trips = pl.concat([
        pl.scan_parquet(p).select(
            pl.col("tpep_pickup_datetime").cast(pl.Datetime("us")),
            pl.col("PULocationID").cast(pl.Int32),
            pl.col("fare_amount").cast(pl.Float64),
            pl.col("trip_distance").cast(pl.Float64),
        )
        for p in files(n)
    ])
    zones = pl.scan_csv(ZONES).select(pl.col("LocationID").cast(pl.Int32), pl.col("Borough"))
    result = (
        trips.filter(
            (pl.col("fare_amount") > 0)
            & (pl.col("trip_distance") > 0)
            & (pl.col("tpep_pickup_datetime") >= start)
            & (pl.col("tpep_pickup_datetime") < end)
        )
        .join(zones, left_on="PULocationID", right_on="LocationID")
        .group_by("Borough", pl.col("tpep_pickup_datetime").dt.hour().alias("hour"))
        .agg(pl.len().alias("trips"), pl.col("fare_amount").mean().alias("avg_fare"))
        .sort("Borough", "hour")
        .collect()  # only here does Polars optimize and execute the plan
    )
    return result.to_pandas()
