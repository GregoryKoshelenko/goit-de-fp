"""Підготовка для локального запуску: заповнює olympic_dataset у своєму MySQL.

На навчальному сервері ці таблиці вже є, там скрипт не потрібен.
Дані: відкриті CSV-файли курсу з ftp.goit.study.
Усі колонки текстові, щоб зберегти порожні й нечислові значення для етапу 2.
"""
import csv
import io

import requests

from configs import SOURCE_DB, mysql_connection

URL = "https://ftp.goit.study/neoversity/{}.csv"
TABLES = ["athlete_bio", "athlete_event_results"]
LONG_COLUMNS = {"description", "special_notes"}


def load_table(cursor, table):
    response = requests.get(URL.format(table), timeout=120)
    response.raise_for_status()
    reader = csv.reader(io.StringIO(response.content.decode("utf-8-sig"), newline=""))
    header = next(reader)

    columns = ", ".join(
        f"`{name}` {'TEXT' if name in LONG_COLUMNS else 'VARCHAR(255)'}" for name in header
    )
    cursor.execute(f"DROP TABLE IF EXISTS `{table}`")
    cursor.execute(f"CREATE TABLE `{table}` ({columns}) CHARACTER SET utf8mb4")

    placeholders = ", ".join(["%s"] * len(header))
    insert = f"INSERT INTO `{table}` VALUES ({placeholders})"
    # Порожнє поле CSV зберігаємо як NULL
    rows = [[value or None for value in row] for row in reader]
    for start in range(0, len(rows), 5000):
        cursor.executemany(insert, rows[start:start + 5000])
    return len(rows)


def main():
    connection = mysql_connection()
    with connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{SOURCE_DB}`")
        cursor.execute(f"USE `{SOURCE_DB}`")
        for table in TABLES:
            print(f"{SOURCE_DB}.{table}: {load_table(cursor, table)} рядків")
        connection.commit()


if __name__ == "__main__":
    main()
