# Superset 4.1.1 + drivers: Spark Thrift Server (PyHive) and PostgreSQL (operator id map)
FROM apache/superset:4.1.1
USER root
RUN pip install --no-cache-dir "pyhive[hive]==0.7.0" "thrift==0.20.0" "thrift-sasl==0.4.3" psycopg2-binary==2.9.10
USER superset
