"""Крок 2. Чистить текстові колонки, прибирає дублікати, пише silver/{table}."""
import os
import re
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.functions import udf
from pyspark.sql.types import StringType

TABLES = ["athlete_bio", "athlete_event_results"]
DATALAKE = Path(os.getenv("DATALAKE_DIR", Path(__file__).resolve().parent / "datalake"))


def clean_text(text):
    """Лишає літери будь-якою мовою, цифри, пробіли та знаки , . " ' -

    Порожнє значення лишається порожнім. Дефіс зберігаємо навмисно: без нього
    вага "58-60" перетворилася б на число 5860 і зіпсувала б середні.
    """
    if text is None:
        return None
    text = re.sub(r"[^\w\s,.\"'-]", "", text)
    return re.sub(r"\s+", " ", text).strip() or None


def main():
    spark = SparkSession.builder.appName("bronze_to_silver").getOrCreate()
    clean_text_udf = udf(clean_text, StringType())
    for table in TABLES:
        df = spark.read.parquet(str(DATALAKE / "bronze" / table))
        before = df.count()

        for name, data_type in df.dtypes:
            if data_type == "string":
                df = df.withColumn(name, clean_text_udf(df[name]))
        df = df.dropDuplicates()

        output = str(DATALAKE / "silver" / table)
        df.write.mode("overwrite").parquet(output)

        df = spark.read.parquet(output)
        print(f"silver/{table}: було {before} рядків, без дублікатів {df.count()}")
        df.show()
    spark.stop()


if __name__ == "__main__":
    main()
