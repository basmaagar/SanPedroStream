"""Shared helpers for every Spark job: session, Kafka options, lakehouse paths (docs/schemas.md §3)."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP", "kafka:9092")
SPACES = ("full", "demo")


def spark_session(app: str) -> SparkSession:
    return SparkSession.builder.appName(app).enableHiveSupport().getOrCreate()


def kafka_options(topic: str, starting: str = "earliest") -> dict[str, str]:
    """Options for spark.readStream.format('kafka'), identity 'spark' (SASL/SCRAM)."""
    password = os.environ["KAFKA_SPARK_PASSWORD"]
    return {
        "kafka.bootstrap.servers": KAFKA_BOOTSTRAP,
        "subscribe": topic,
        "startingOffsets": starting,
        "failOnDataLoss": "true",
        "kafka.security.protocol": "SASL_PLAINTEXT",
        "kafka.sasl.mechanism": "SCRAM-SHA-512",
        "kafka.sasl.jaas.config": (
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="spark" password="{password}";'),
        "groupIdPrefix": "spark-kafka-",  # matches the prefixed ACL
    }


def table_path(layer: str, space: str, version: str, table: str) -> str:
    assert layer in ("bronze", "silver", "gold") and space in SPACES
    return f"s3a://{layer}/{space}/{version}/{table}"


def checkpoint_path(space: str, version: str, query: str) -> str:
    assert space in SPACES
    return f"s3a://checkpoints/{space}/{version}/{query}"


def metastore_db(layer: str, space: str) -> str:
    return f"{layer}_{space}"


def register_delta_table(spark: SparkSession, layer: str, space: str, version: str, table: str) -> str:
    """Declare a Delta table in the Hive Metastore as <layer>_<space>.<table>_<version>."""
    db = metastore_db(layer, space)
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db} LOCATION 's3a://{layer}/{space}/_db'")
    name = f"{db}.{table}_{version}"
    spark.sql(f"CREATE TABLE IF NOT EXISTS {name} USING DELTA "
              f"LOCATION '{table_path(layer, space, version, table)}'")
    return name
