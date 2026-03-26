"""
streaming/spark_streaming_pipeline.py

FIX: Added kafka connector JAR to Spark session config.
     PySpark does not bundle the Kafka source — it must be specified via
     spark.jars.packages so Spark downloads it automatically on first run.
"""

from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, row_number
from pyspark.sql.functions import sum as spark_sum
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType
)
from pyspark.sql.window import Window

BRONZE_PATH     = "data/streaming/bronze"
SILVER_DRV_PATH = "data/streaming/silver_drivers"
SILVER_CON_PATH = "data/streaming/silver_constructors"
GOLD_DRV_PATH   = "data/streaming/gold_drivers"
GOLD_CON_PATH   = "data/streaming/gold_constructors"

# FIX: tell Spark to download the Kafka connector JAR automatically
spark = (
    SparkSession.builder
    .appName("F1 Streaming Pipeline")
    .master("local[*]")
    .config(
        "spark.jars.packages",
        "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1"
    )
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("Season",      IntegerType()),
    StructField("Round",       IntegerType()),
    StructField("Driver",      StringType()),
    StructField("Constructor", StringType()),
    StructField("Position",    IntegerType()),
    StructField("Points",      IntegerType()),
])

raw_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "f1-results")
    .option("startingOffsets", "earliest")
    .load()
)

parsed = (
    raw_df
    .select(from_json(col("value").cast("string"), schema).alias("d"))
    .select("d.*")
)

# BRONZE — append raw events
bronze_query = (
    parsed.writeStream
    .format("parquet")
    .outputMode("append")
    .option("path", BRONZE_PATH)
    .option("checkpointLocation", BRONZE_PATH + "_ckpt")
    .partitionBy("Season")
    .start()
)
print("Bronze stream started.")

# SILVER + GOLD via foreachBatch (window functions need static DF)
def write_silver_and_gold(batch_df, batch_id):
    if batch_df.count() == 0:
        return

    # Silver — driver totals
    silver_drv = (
        batch_df.groupBy("Season", "Driver", "Constructor")
        .agg(spark_sum("Points").alias("Total_Points"))
    )
    silver_drv.write.mode("append").partitionBy("Season").parquet(SILVER_DRV_PATH)

    # Silver — constructor totals
    silver_con = (
        batch_df.groupBy("Season", "Constructor")
        .agg(spark_sum("Points").alias("Total_Points"))
    )
    silver_con.write.mode("append").partitionBy("Season").parquet(SILVER_CON_PATH)

    # Gold — top 3 drivers
    win = Window.partitionBy("Season").orderBy(col("Total_Points").desc())
    gold_drv = (
        silver_drv
        .withColumn("rank", row_number().over(win))
        .filter(col("rank") <= 3)
    )
    gold_drv.write.mode("append").parquet(GOLD_DRV_PATH)

    # Gold — top constructor
    win2 = Window.partitionBy("Season").orderBy(col("Total_Points").desc())
    gold_con = (
        silver_con
        .withColumn("rank", row_number().over(win2))
        .filter(col("rank") == 1)
    )
    gold_con.write.mode("append").parquet(GOLD_CON_PATH)

    print(f"Batch {batch_id}: {batch_df.count()} records → Silver + Gold written.")


silver_gold_query = (
    parsed.writeStream
    .foreachBatch(write_silver_and_gold)
    .option("checkpointLocation", SILVER_DRV_PATH + "_ckpt")
    .trigger(processingTime="10 seconds")
    .start()
)
print("Silver/Gold stream started.")
print("Waiting for data from Kafka... (start producer.py in another terminal)")

spark.streams.awaitAnyTermination()
