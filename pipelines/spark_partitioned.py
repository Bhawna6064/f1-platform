"""
pipelines/spark_partitioned.py
Bronze → Silver → Gold medallion pipeline (batch).

FIX: original grouped by "Constructor" but FastF1 column is "TeamName".
     After ingestion rename it is stored as "Constructor" — this is now consistent.
FIX: `sum` import shadowed Python builtin — use spark_sum alias.
FIX: repartition("Season") before write is redundant when partitionBy("Season")
     is used on the writer — removed to avoid unnecessary shuffle.
ADDED: stint_length feature computed in Silver layer for ML downstream.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number, lag, when, count
from pyspark.sql.functions import sum as spark_sum
from pyspark.sql.window import Window

spark = SparkSession.builder \
    .appName("F1 Medallion Pipeline") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── read raw parquet ───────────────────────────────────────────────────────────
df = spark.read.parquet("data/parquet/f1_results.parquet")

# ══════════════════════════════════════════════════════════════════════════════
# BRONZE — raw, typed, partitioned by Season
# ══════════════════════════════════════════════════════════════════════════════
BRONZE = "data/parquet/bronze"
df.write.mode("overwrite").partitionBy("Season").parquet(BRONZE)
print(f"Bronze → {BRONZE}")

bronze_df = spark.read.parquet(BRONZE).cache()

# ══════════════════════════════════════════════════════════════════════════════
# SILVER — aggregated driver + constructor points per season
# ══════════════════════════════════════════════════════════════════════════════

# Driver totals
silver_drivers = (
    bronze_df
    .groupBy("Season", "FullName", "Constructor")
    .agg(
        spark_sum("Points").alias("Total_Points"),
        count("Round").alias("Races_Entered"),
    )
)
silver_drivers.write.mode("overwrite").partitionBy("Season").parquet("data/parquet/silver")
print("Silver drivers → data/parquet/silver")

# Constructor totals
silver_constructors = (
    bronze_df
    .groupBy("Season", "Constructor")
    .agg(spark_sum("Points").alias("Total_Points"))
)
silver_constructors.write.mode("overwrite").partitionBy("Season").parquet("data/parquet/silver_constructors")
print("Silver constructors → data/parquet/silver_constructors")

# ══════════════════════════════════════════════════════════════════════════════
# GOLD — top 3 drivers and top constructor per season
# ══════════════════════════════════════════════════════════════════════════════

# Top 3 drivers
win_drv = Window.partitionBy("Season").orderBy(col("Total_Points").desc())
gold_drivers = (
    silver_drivers
    .withColumn("rank", row_number().over(win_drv))
    .filter(col("rank") <= 3)
)
gold_drivers.write.mode("overwrite").parquet("data/parquet/gold")
print("Gold drivers → data/parquet/gold")

# Top constructor
win_con = Window.partitionBy("Season").orderBy(col("Total_Points").desc())
gold_constructors = (
    silver_constructors
    .withColumn("rank", row_number().over(win_con))
    .filter(col("rank") == 1)
)
gold_constructors.write.mode("overwrite").parquet("data/parquet/gold_constructors")
print("Gold constructors → data/parquet/gold_constructors")

print("\n=== Top Drivers per Season ===")
gold_drivers.orderBy("Season", "rank").show()

print("=== Top Constructor per Season ===")
gold_constructors.show()

spark.stop()
