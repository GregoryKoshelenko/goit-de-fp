"""Виводить перші повідомлення вихідного топіку й таблицю результату."""
import json

from kafka import KafkaConsumer, TopicPartition

from configs import OUTPUT_TOPIC, RESULT_DB, RESULT_TABLE, kafka_client_config, mysql_connection

LIMIT = 15


def show_topic():
    consumer = KafkaConsumer(**kafka_client_config())
    partitions = [
        TopicPartition(OUTPUT_TOPIC, number) for number in consumer.partitions_for_topic(OUTPUT_TOPIC)
    ]
    total = sum(consumer.end_offsets(partitions).values())
    consumer.assign(partitions)
    consumer.seek_to_beginning()
    print(f"Топік {OUTPUT_TOPIC}, повідомлень: {total}")
    for number, message in enumerate(consumer, start=1):
        print(json.dumps(json.loads(message.value), ensure_ascii=False))
        if number >= min(LIMIT, total):
            break
    consumer.close()


def show_table():
    connection = mysql_connection(database=RESULT_DB)
    with connection, connection.cursor() as cursor:
        cursor.execute(f"SELECT COUNT(*) FROM `{RESULT_TABLE}`")
        print(f"\nТаблиця {RESULT_DB}.{RESULT_TABLE}, рядків: {cursor.fetchone()[0]}")
        cursor.execute(f"SELECT * FROM `{RESULT_TABLE}` LIMIT {LIMIT}")
        print(" | ".join(column[0] for column in cursor.description))
        for row in cursor.fetchall():
            print(" | ".join(str(value) for value in row))


if __name__ == "__main__":
    show_topic()
    show_table()
