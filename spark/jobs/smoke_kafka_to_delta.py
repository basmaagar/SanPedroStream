"""Day-1 end-to-end smoke test (plan, jour 1, membre 3, étape 4).

Reads everything in a Kafka topic once (availableNow), parses the AIS JSON, writes a Delta table
in the gold bucket, declares it in the Hive Metastore, and prints the row count.
Check afterwards from the Thrift Server:
  docker compose exec thrift /opt/spark/bin/beeline -u jdbc:hive2://localhost:10000 \
      -e "SELECT count(*) FROM gold_full.smoke_ais_v1"
"""
import argparse

from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

from spark.jobs.common import (checkpoint_path, kafka_options, register_delta_table, spark_session,
                               table_path)

COLUMNS = ["MMSI", "BaseDateTime", "LAT", "LON", "SOG", "COG", "Heading", "VesselName", "IMO",
           "CallSign", "VesselType", "Status", "Length", "Width", "Draft", "Cargo", "TransceiverClass"]
AIS_SCHEMA = StructType([StructField(c, StringType()) for c in COLUMNS])


def parse(df):
    return (df.select(F.col("key").cast("string").alias("kafka_key"),
                      F.from_json(F.col("value").cast("string"), AIS_SCHEMA).alias("m"),
                      "topic", "partition", "offset")
              .select("kafka_key", "m.*", "topic", "partition", "offset")
              .withColumn("ingestion_timestamp", F.current_timestamp()))


def main():
    p = argparse.ArgumentParser()
    p.add_argument("--topic", default="ais.replay")
    p.add_argument("--space", default="full")
    a = p.parse_args()
    spark = spark_session("smoke-kafka-to-delta")
    src = spark.readStream.format("kafka").options(**kafka_options(a.topic)).load()
    q = (parse(src).writeStream.format("delta")
         .option("checkpointLocation", checkpoint_path(a.space, "v1", "smoke_ais"))
         .trigger(availableNow=True)
         .start(table_path("gold", a.space, "v1", "smoke_ais")))
    q.awaitTermination()
    name = register_delta_table(spark, "gold", a.space, "v1", "smoke_ais")
    print(f"SMOKE OK: {name} has {spark.table(name).count()} rows")


if __name__ == "__main__":
    main()
