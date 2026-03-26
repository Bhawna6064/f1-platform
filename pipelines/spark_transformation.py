"""
pipelines/spark_transformation.py
Basic Spark aggregation: total points per driver across all loaded seasons.

FIX: `from pyspark.sql.functions import sum` shadows Python's builtin sum.
     Use aliased import `_sum` throughout, or import as `spark_sum`.
FIX: write mode set to overwrite so re-runs don't fail.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col
from pyspark.sql.functions import sum as spark_sum

spark = SparkSession.builder \
    .appName("F1 Transformation") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── read ───────────────────────────────────────────────────────────────────────
df = spark.read.parquet("data/parquet/f1_results.parquet")

print("=== Schema ===")
df.printSchema()

print("=== Sample ===")
df.show(5)

# ── aggregate: total points per driver ────────────────────────────────────────
driver_points = (
    df.groupBy("FullName")
      .agg(spark_sum("Points").alias("Total_Points"))
      .orderBy(col("Total_Points").desc())
)

print("=== Driver Points ===")
driver_points.show()

# ── save ───────────────────────────────────────────────────────────────────────
driver_points.write.mode("overwrite").parquet("data/parquet/driver_standings")
print("Saved → data/parquet/driver_standings")

spark.stop()
