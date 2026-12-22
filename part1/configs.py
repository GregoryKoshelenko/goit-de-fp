"""Спільні налаштування частини 1: MySQL, Kafka, Spark."""
import os

from pyspark.sql import SparkSession

MY_NAME = "koshelenko"

# --- MySQL ---
# Типово підключаємося до локального сервера. Для навчального сервера задайте
# змінні середовища, у код паролі не пишемо.
MYSQL_HOST = os.getenv("MYSQL_HOST", "localhost")
MYSQL_PORT = int(os.getenv("MYSQL_PORT", "3306"))
MYSQL_USER = os.getenv("MYSQL_USER", "root")
MYSQL_PASSWORD = os.getenv("MYSQL_PASSWORD", "")

SOURCE_DB = "olympic_dataset"
RESULT_DB = os.getenv("RESULT_DB", MY_NAME)
RESULT_TABLE = "athlete_enriched_agg"

# --- Kafka ---
KAFKA_SERVERS = os.getenv("KAFKA_SERVERS", "localhost:9092")
KAFKA_USERNAME = os.getenv("KAFKA_USERNAME")
KAFKA_PASSWORD = os.getenv("KAFKA_PASSWORD")

INPUT_TOPIC = f"{MY_NAME}_athlete_event_results"
OUTPUT_TOPIC = f"{MY_NAME}_athlete_enriched_agg"

# --- Spark ---
CHECKPOINT_DIR = os.getenv("CHECKPOINT_DIR", "checkpoints/athlete_enriched_agg")
SPARK_PACKAGES = ",".join([
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.7",
    "com.mysql:mysql-connector-j:8.4.0",
])


def jdbc_options(database, table):
    """Параметри для spark.read / df.write у форматі jdbc."""
    return {
        "url": f"jdbc:mysql://{MYSQL_HOST}:{MYSQL_PORT}/{database}",
        "driver": "com.mysql.cj.jdbc.Driver",
        "dbtable": table,
        "user": MYSQL_USER,
        "password": MYSQL_PASSWORD,
    }


def kafka_options():
    """Параметри підключення до Kafka для Spark."""
    options = {"kafka.bootstrap.servers": KAFKA_SERVERS}
    if KAFKA_USERNAME:
        options.update({
            "kafka.security.protocol": "SASL_PLAINTEXT",
            "kafka.sasl.mechanism": "PLAIN",
            "kafka.sasl.jaas.config": (
                "org.apache.kafka.common.security.plain.PlainLoginModule required "
                f'username="{KAFKA_USERNAME}" password="{KAFKA_PASSWORD}";'
            ),
        })
    return options


def kafka_client_config():
    """Ті самі параметри для бібліотеки kafka-python."""
    config = {"bootstrap_servers": KAFKA_SERVERS.split(",")}
    if KAFKA_USERNAME:
        config.update(
            security_protocol="SASL_PLAINTEXT",
            sasl_mechanism="PLAIN",
            sasl_plain_username=KAFKA_USERNAME,
            sasl_plain_password=KAFKA_PASSWORD,
        )
    return config


def mysql_connection(**kwargs):
    import pymysql

    return pymysql.connect(
        host=MYSQL_HOST, port=MYSQL_PORT, user=MYSQL_USER,
        password=MYSQL_PASSWORD, charset="utf8mb4", **kwargs,
    )


def create_spark(app_name):
    spark = (
        SparkSession.builder.appName(app_name)
        .config("spark.jars.packages", SPARK_PACKAGES)
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark
