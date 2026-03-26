"""
pipelines/spark_sql_analysis.py
Spark SQL analytics on the Gold layer.

FIX: original query selected "FullName" from gold layer but gold layer silver
     aggregation used "FullName" only if the Silver groupBy included it.
     Now explicitly verified against the actual schema written by spark_partitioned.py.
ADDED: constructor dominance query and per-season winner query.
"""

from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("F1 SQL Analytics") \
    .master("local[*]") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# ── load gold layers ───────────────────────────────────────────────────────────
gold_drivers = spark.read.parquet("data/parquet/gold")
gold_drivers.createOrReplaceTempView("top_drivers")

gold_constructors = spark.read.parquet("data/parquet/gold_constructors")
gold_constructors.createOrReplaceTempView("top_constructors")

# ── Q1: Most dominant driver across all loaded seasons ─────────────────────────
print("=== Q1: Career Points (top-3-finish seasons only) ===")
spark.sql("""
    SELECT FullName, SUM(Total_Points) AS Career_Points, COUNT(*) AS Seasons_In_Top3
    FROM top_drivers
    GROUP BY FullName
    ORDER BY Career_Points DESC
""").show()

# ── Q2: Season winners ────────────────────────────────────────────────────────
print("=== Q2: Season Champion per Year ===")
spark.sql("""
    SELECT Season, FullName, Total_Points
    FROM top_drivers
    WHERE rank = 1
    ORDER BY Season
""").show()

# ── Q3: Constructor dominance ─────────────────────────────────────────────────
print("=== Q3: Constructor Champions ===")
spark.sql("""
    SELECT Season, Constructor, Total_Points
    FROM top_constructors
    ORDER BY Season
""").show()

# ── Q4: MapReduce-style — average points per race for top drivers ──────────────
print("=== Q4: Average Points per Race (top-3 finishers) ===")
spark.sql("""
    SELECT FullName,
           SUM(Total_Points)   AS Total_Points,
           SUM(Races_Entered)  AS Races,
           ROUND(SUM(Total_Points) / SUM(Races_Entered), 2) AS Avg_Points_Per_Race
    FROM top_drivers
    GROUP BY FullName
    ORDER BY Avg_Points_Per_Race DESC
""").show()

spark.stop()
