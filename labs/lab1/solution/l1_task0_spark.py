"""Task 0: start Spark in local mode. Spark UI: http://localhost:4040 (in Codespaces: the PORTS tab)."""
import sys

from pyspark.sql import SparkSession

spark = (SparkSession.builder.master("local[*]").appName("L1")
         .config("spark.driver.memory", "4g")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
print("Spark", spark.version, "| cores (defaultParallelism):", spark.sparkContext.defaultParallelism)
print("Spark UI:", spark.sparkContext.uiWebUrl)
print("spark.driver.memory =", spark.conf.get("spark.driver.memory"))

# In a notebook, keep the session open and look at the Environment tab in the Spark UI.
if "--wait" in sys.argv:
    input("Session is running. Press Enter to stop. ")
spark.stop()
