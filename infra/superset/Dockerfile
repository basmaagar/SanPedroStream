# Superset 4.1.1 + drivers: Spark Thrift Server (PyHive) and PostgreSQL (operator id map)
FROM apache/superset:4.1.1
USER root
# pure-sasl instead of the "sasl" C extension (no compiler in the image)
RUN pip install --no-cache-dir "pyhive==0.7.0" "thrift==0.20.0" "thrift-sasl==0.4.3" "pure-sasl==0.6.2" psycopg2-binary==2.9.10
USER superset