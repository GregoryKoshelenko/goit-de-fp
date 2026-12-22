"""Крок 3. Об'єднує таблиці silver і рахує середні зріст та вагу в gold/avg_stats."""
import os
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DATALAKE = Path(os.getenv("DATALAKE_DIR", Path(__file__).resolve().parent / "datalake"))


def main():
    spark = SparkSession.builder.appName("silver_to_gold").getOrCreate()

    # country_noc є в обох таблицях, беремо країну самого атлета з athlete_bio
    bio = spark.read.parquet(str(DATALAKE / "silver" / "athlete_bio")).select(
        "athlete_id",
        "sex",
        "country_noc",
        F.col("height").cast("double").alias("height"),
        F.col("weight").cast("double").alias("weight"),
    )
    # Порожні й нечислові значення cast перетворив на NULL
    bio = bio.dropna(subset=["height", "weight"])
    results = spark.read.parquet(str(DATALAKE / "silver" / "athlete_event_results")).select(
        "athlete_id", "sport", F.coalesce("medal", F.lit("No medal")).alias("medal")
    )

    avg_stats = (
        results.join(bio, "athlete_id")
        .groupBy("sport", "medal", "sex", "country_noc")
        .agg(F.avg("height").alias("avg_height"), F.avg("weight").alias("avg_weight"))
        .withColumn("timestamp", F.current_timestamp())
    )

    output = str(DATALAKE / "gold" / "avg_stats")
    avg_stats.write.mode("overwrite").parquet(output)

    df = spark.read.parquet(output)
    print(f"gold/avg_stats: {df.count()} рядків")
    df.show()
    spark.stop()


if __name__ == "__main__":
    main()
