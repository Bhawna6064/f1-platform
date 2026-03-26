"""
tests/test_pipeline.py
Unit tests for batch pipeline logic.
Uses a small in-memory Spark DataFrame — no files needed.
"""

import pytest
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, row_number
from pyspark.sql.functions import sum as spark_sum
from pyspark.sql.window import Window


@pytest.fixture(scope="module")
def spark():
    s = (SparkSession.builder
         .appName("F1Tests")
         .master("local[1]")
         .getOrCreate())
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


@pytest.fixture(scope="module")
def sample_df(spark):
    data = [
        (2022, 1, "Max Verstappen",  "Red Bull Racing", 1, 25),
        (2022, 1, "Lewis Hamilton",  "Mercedes",        2, 18),
        (2022, 2, "Max Verstappen",  "Red Bull Racing", 1, 25),
        (2022, 2, "Charles Leclerc", "Ferrari",         2, 18),
        (2023, 1, "Lewis Hamilton",  "Mercedes",        1, 25),
        (2023, 1, "Max Verstappen",  "Red Bull Racing", 2, 18),
    ]
    return spark.createDataFrame(
        data,
        ["Season", "Round", "FullName", "Constructor", "Position", "Points"]
    )


def test_driver_aggregation(spark, sample_df):
    result = (
        sample_df.groupBy("Season", "FullName")
        .agg(spark_sum("Points").alias("Total_Points"))
    )
    verstappen_2022 = (
        result.filter((col("Season") == 2022) & (col("FullName") == "Max Verstappen"))
        .select("Total_Points")
        .collect()[0][0]
    )
    assert verstappen_2022 == 50, f"Expected 50, got {verstappen_2022}"


def test_gold_top3(spark, sample_df):
    silver = (
        sample_df.groupBy("Season", "FullName")
        .agg(spark_sum("Points").alias("Total_Points"))
    )
    win = Window.partitionBy("Season").orderBy(col("Total_Points").desc())
    gold = silver.withColumn("rank", row_number().over(win)).filter(col("rank") <= 3)
    # 2022 has 3 drivers, 2023 has 2 — all should be <= rank 3
    assert gold.count() == 5


def test_constructor_aggregation(spark, sample_df):
    result = (
        sample_df.groupBy("Season", "Constructor")
        .agg(spark_sum("Points").alias("Total_Points"))
    )
    rb_2022 = (
        result.filter((col("Season") == 2022) & (col("Constructor") == "Red Bull Racing"))
        .select("Total_Points")
        .collect()[0][0]
    )
    assert rb_2022 == 50


def test_schema_has_required_columns(sample_df):
    required = {"Season", "Round", "FullName", "Constructor", "Position", "Points"}
    assert required.issubset(set(sample_df.columns))
