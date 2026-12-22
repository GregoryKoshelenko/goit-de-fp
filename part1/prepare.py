"""Чистий старт: створює заново два топіки, таблицю результату й checkpoint."""
import shutil
import time

from kafka.admin import KafkaAdminClient, NewTopic

from configs import (
    CHECKPOINT_DIR,
    INPUT_TOPIC,
    OUTPUT_TOPIC,
    RESULT_DB,
    RESULT_TABLE,
    kafka_client_config,
    mysql_connection,
)

TOPICS = [INPUT_TOPIC, OUTPUT_TOPIC]


def recreate_topics():
    admin = KafkaAdminClient(**kafka_client_config())
    existing = [topic for topic in TOPICS if topic in admin.list_topics()]
    if existing:
        admin.delete_topics(existing)
        while any(topic in admin.list_topics() for topic in TOPICS):
            time.sleep(0.5)
    admin.create_topics([NewTopic(topic, 2, 1) for topic in TOPICS])
    admin.close()
    print("Топіки:", ", ".join(TOPICS))


def recreate_table():
    connection = mysql_connection()
    with connection, connection.cursor() as cursor:
        cursor.execute(f"CREATE DATABASE IF NOT EXISTS `{RESULT_DB}`")
        cursor.execute(f"DROP TABLE IF EXISTS `{RESULT_DB}`.`{RESULT_TABLE}`")
        # Первинний ключ дає змогу оновлювати групу, а не додавати дублі.
        # utf8mb4_bin розрізняє літери з діакритикою.
        cursor.execute(f"""
            CREATE TABLE `{RESULT_DB}`.`{RESULT_TABLE}` (
                sport VARCHAR(100), medal VARCHAR(20), sex VARCHAR(20), country_noc VARCHAR(10),
                avg_height DOUBLE, avg_weight DOUBLE, `timestamp` DATETIME,
                PRIMARY KEY (sport, medal, sex, country_noc)
            ) CHARACTER SET utf8mb4 COLLATE utf8mb4_bin
        """)
    print(f"Таблиця: {RESULT_DB}.{RESULT_TABLE}")


if __name__ == "__main__":
    recreate_topics()
    recreate_table()
    shutil.rmtree(CHECKPOINT_DIR, ignore_errors=True)
