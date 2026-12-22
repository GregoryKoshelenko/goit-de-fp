"""Частина 1. Building an End-to-End Streaming Pipeline.

    python streaming_pipeline.py          працює безперервно, зупинка Ctrl+C
    python streaming_pipeline.py --once   обробляє все, що є в топіку, і завершується
"""
import argparse
import time

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from configs import (
    CHECKPOINT_DIR,
    INPUT_TOPIC,
    OUTPUT_TOPIC,
    RESULT_DB,
    RESULT_TABLE,
    SOURCE_DB,
    create_spark,
    jdbc_options,
    kafka_options,
    mysql_connection,
)

KEYS = ["sport", "medal", "sex", "country_noc"]
STAGING_TABLE = f"{RESULT_TABLE}_staging"

EVENT_SCHEMA = StructType([
    StructField(name, StringType())
    for name in [
        "edition", "edition_id", "country_noc", "sport", "event", "result_id",
        "athlete", "athlete_id", "pos", "medal", "isTeamSport",
    ]
])


def read_athlete_bio(spark):
    # Етап 1: читання фізичних показників атлетів із MySQL таблиці olympic_dataset.athlete_bio
    bio = spark.read.format("jdbc").options(**jdbc_options(SOURCE_DB, "athlete_bio")).load()

    # Етап 2: відкидаємо рядки, де зріст або вага порожні чи не є числами.
    # cast дає NULL для порожнього значення й тексту на кшталт "58-60",
    # а рядок "nan" перетворює на NaN, тому перевіряємо обидва випадки.
    bio = bio.select(
        F.col("athlete_id").cast("string").alias("athlete_id"),
        "sex",
        "country_noc",
        F.col("height").cast("double").alias("height"),
        F.col("weight").cast("double").alias("weight"),
    )
    for column in ("height", "weight"):
        bio = bio.filter(F.col(column).isNotNull() & ~F.isnan(column))
    return bio


def publish_event_results(spark):
    # Етап 3.1: читання athlete_event_results із MySQL і запис у Kafka-топік у форматі JSON
    events = (
        spark.read.format("jdbc")
        .options(**jdbc_options(SOURCE_DB, "athlete_event_results"))
        .load()
    )
    (
        events.select(
            F.col("athlete_id").cast("string").alias("key"),
            F.to_json(F.struct("*")).alias("value"),
        )
        .write.format("kafka")
        .options(**kafka_options())
        .option("topic", INPUT_TOPIC)
        .save()
    )


def read_event_stream(spark):
    # Етап 3.2: читання результатів змагань із Kafka-топіку.
    # JSON розкладаємо так, щоб кожне поле стало окремою колонкою.
    return (
        spark.readStream.format("kafka")
        .options(**kafka_options())
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "earliest")
        .option("maxOffsetsPerTrigger", 100_000)
        .load()
        .select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("event"))
        .select("event.*")
    )


def enrich_and_aggregate(events, bio):
    # Етап 4: об'єднання результатів змагань із біологічними даними за athlete_id.
    # country_noc є в обох таблицях, беремо країну самого атлета з athlete_bio.
    enriched = events.drop("country_noc").join(F.broadcast(bio), "athlete_id")

    # Відсутність медалі (NULL, порожній рядок або "nan") робимо окремою категорією
    medal = F.when(F.col("medal").isin("Gold", "Silver", "Bronze"), F.col("medal"))
    enriched = enriched.withColumn("medal", F.coalesce(medal, F.lit("No medal")))

    # Етап 5: середній зріст і вага для кожного виду спорту, медалі, статі й країни
    # та час розрахунку. Spark зберігає стан між мікробатчами, тому середнє
    # рахується за всіма отриманими даними, а не лише за останнім батчем.
    return (
        enriched.groupBy(*KEYS)
        .agg(F.avg("height").alias("avg_height"), F.avg("weight").alias("avg_weight"))
        .withColumn("timestamp", F.current_timestamp())
    )


def write_batch(batch_df, batch_id):
    """Етап 6: fan-out кожного мікробатчу у два приймачі."""
    batch_df = batch_df.persist()
    try:
        # Етап 6.а): запис у вихідний Kafka-топік
        (
            batch_df.select(
                F.to_json(F.struct(*KEYS)).alias("key"),
                F.to_json(F.struct("*")).alias("value"),
            )
            .write.format("kafka")
            .options(**kafka_options())
            .option("topic", OUTPUT_TOPIC)
            .save()
        )

        # Етап 6.б): запис у базу даних. Батч потрапляє в проміжну таблицю,
        # а звідти однією командою оновлює середні в таблиці результату.
        (
            batch_df.write.format("jdbc")
            .options(**jdbc_options(RESULT_DB, STAGING_TABLE))
            .mode("overwrite")
            .save()
        )
        columns = ", ".join(f"`{name}`" for name in batch_df.columns)
        connection = mysql_connection(database=RESULT_DB)
        with connection, connection.cursor() as cursor:
            cursor.execute(f"""
                INSERT INTO `{RESULT_TABLE}` ({columns})
                SELECT * FROM (SELECT {columns} FROM `{STAGING_TABLE}`) AS batch
                ON DUPLICATE KEY UPDATE
                    avg_height = batch.avg_height,
                    avg_weight = batch.avg_weight,
                    `timestamp` = batch.`timestamp`
            """)
            cursor.execute(f"DROP TABLE `{STAGING_TABLE}`")
            connection.commit()
        print(f"Мікробатч {batch_id}: оновлено груп {batch_df.count()}", flush=True)
    finally:
        batch_df.unpersist()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="обробити наявні дані й завершити")
    args = parser.parse_args()

    spark = create_spark("olympic-streaming-pipeline")
    bio = read_athlete_bio(spark)
    publish_event_results(spark)
    result = enrich_and_aggregate(read_event_stream(spark), bio)

    # Етап 6: стрим через forEachBatch
    writer = (
        result.writeStream.outputMode("update")
        .foreachBatch(write_batch)
        .option("checkpointLocation", CHECKPOINT_DIR)
    )
    trigger = {"availableNow": True} if args.once else {"processingTime": "10 seconds"}
    query = writer.trigger(**trigger).start()
    try:
        while query.isActive:
            time.sleep(1)
        query.awaitTermination()  # якщо стрим упав, покаже причину
    except KeyboardInterrupt:
        query.stop()
        print("Зупинено")
    spark.stop()


if __name__ == "__main__":
    main()
