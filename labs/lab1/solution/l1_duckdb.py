"""L1, DuckDB: trips and average fare by borough and pickup hour (SQL directly on Parquet)."""
import duckdb

import use_starter  # noqa: F401  (puts ../starter on sys.path)
from common import ZONES, date_range, files


def query(n):
    start, end = date_range(n)
    file_list = ", ".join(f"'{p}'" for p in files(n))
    sql = f"""
        WITH t AS (
            SELECT tpep_pickup_datetime AS pickup,
                   CAST(PULocationID AS INTEGER) AS location_id,
                   CAST(fare_amount AS DOUBLE) AS fare
            FROM read_parquet([{file_list}], union_by_name = true)
            WHERE fare_amount > 0 AND trip_distance > 0
              AND tpep_pickup_datetime >= TIMESTAMP '{start:%Y-%m-%d %H:%M:%S}'
              AND tpep_pickup_datetime <  TIMESTAMP '{end:%Y-%m-%d %H:%M:%S}'
        )
        SELECT z.Borough, hour(t.pickup) AS hour,
               count(*) AS trips, avg(t.fare) AS avg_fare
        FROM t JOIN read_csv('{ZONES}') AS z ON t.location_id = z.LocationID
        GROUP BY ALL
        ORDER BY z.Borough, hour
    """
    return duckdb.connect().execute(sql).df()
