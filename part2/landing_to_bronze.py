"""Крок 1. Завантажує CSV-файли курсу й зберігає їх у bronze/{table} як Parquet."""
import os
from pathlib import Path

import requests
from pyspark.sql import SparkSession

URL = "https://ftp.goit.study/neoversity/{}.csv"
TABLES = ["athlete_bio", "athlete_event_results"]
# Усі шари лежать поруч зі скриптом, інше місце задає змінна DATALAKE_DIR
DATALAKE = Path(os.getenv("DATALAKE_DIR", Path(__file__).resolve().parent / "datalake"))


def download_data(table):
    """Зберігає файл в оригінальному форматі csv і повертає шлях до нього."""
    url = URL.format(table)
    path = DATALAKE / "landing" / f"{table}.csv"
    path.parent.mkdir(parents=True, exist_ok=True)
    print(f"Завантажую {url}")
    response = requests.get(url, timeout=120)
    response.raise_for_status()
    path.write_bytes(response.content)
    return path


def main():
    spark = SparkSession.builder.appName("landing_to_bronze").getOrCreate()
    for table in TABLES:
        path = download_data(table)
        # У CSV лапки всередині поля подвоєні, тому escape теж лапка
        df = spark.read.csv(str(path), header=True, inferSchema=True, escape='"')

        output = str(DATALAKE / "bronze" / table)
        df.write.mode("overwrite").parquet(output)

        df = spark.read.parquet(output)
        print(f"bronze/{table}: {df.count()} рядків")
        df.show()
    spark.stop()


if __name__ == "__main__":
    main()
