# Airflow 2.10.5 + Java 17 + Spark client (SparkSubmitOperator, client mode, batch jobs only)
FROM apache/airflow:2.10.5-python3.10
USER root
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
 && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
USER airflow
RUN pip install --no-cache-dir \
      "apache-airflow==2.10.5" "apache-airflow-providers-apache-spark" "apache-airflow-providers-docker" "psycopg2-binary" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-2.10.5/constraints-3.10.txt" \
 && pip install --no-cache-dir "pyspark==3.5.3"