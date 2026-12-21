"""L1, PySpark: trips and average fare by borough and pickup hour."""
from pyspark.sql import SparkSession, functions as F

import use_starter  # noqa: F401  (puts ../starter on sys.path)
from common import ZONES, date_range, files

spark = None


def prepare():
    """Starts the JVM and the session. bench.py measures this separately from the query."""
    global spark
    spark = (
        SparkSession.builder.master("local[*]")
        .appName("L1")
        .config("spark.driver.memory", "4g")         # in local mode the executors live in the driver JVM
        .config("spark.sql.session.timeZone", "UTC")  # same hours as pandas, no time zone shift
        .getOrCreate()
    )


def query(n):
    start, end = date_range(n)
    parts = [
        spark.read.parquet(p).select(
            F.col("tpep_pickup_datetime").cast("timestamp").alias("pickup"),
            F.col("PULocationID").cast("int").alias("location_id"),
            F.col("fare_amount").cast("double").alias("fare"),
            F.col("trip_distance").cast("double").alias("distance"),
        )
        for p in files(n)
    ]
    trips = parts[0]
    for part in parts[1:]:
        trips = trips.unionByName(part)
    zones = (
        spark.read.option("header", True).option("inferSchema", True).csv(str(ZONES))
        .select(F.col("LocationID").cast("int").alias("location_id"), "Borough")
    )
    lower = F.lit(f"{start:%Y-%m-%d %H:%M:%S}").cast("timestamp")
    upper = F.lit(f"{end:%Y-%m-%d %H:%M:%S}").cast("timestamp")
    result = (
        trips.where((F.col("fare") > 0) & (F.col("distance") > 0)
                    & (F.col("pickup") >= lower) & (F.col("pickup") < upper))
        .join(F.broadcast(zones), "location_id")
        .groupBy("Borough", F.hour("pickup").alias("hour"))
        .agg(F.count("*").alias("trips"), F.avg("fare").alias("avg_fare"))
        .orderBy("Borough", "hour")
    )
    return result.toPandas()  # only this action triggers the computation
