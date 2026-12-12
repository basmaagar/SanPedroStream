# One Spark image for: master/worker (batch jobs), Thrift Server, streaming services, spark-submit client.
FROM apache/spark:3.5.3-scala2.12-java17-python3-ubuntu
USER root
ARG M=https://repo1.maven.org/maven2
# Delta Lake 3.2.1 (Spark 3.5), S3A for Hadoop 3.3.4, Kafka source for Spark 3.5.3
ADD --chmod=644 ${M}/io/delta/delta-spark_2.12/3.2.1/delta-spark_2.12-3.2.1.jar /opt/spark/jars/
ADD --chmod=644 ${M}/io/delta/delta-storage/3.2.1/delta-storage-3.2.1.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar /opt/spark/jars/
ADD --chmod=644 ${M}/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar /opt/spark/jars/
ADD --chmod=644 ${M}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar /opt/spark/jars/

COPY requirements.txt /tmp/requirements.txt
# delta-spark without deps: PySpark already ships with the image
RUN pip install --no-cache-dir --no-deps delta-spark==3.2.1 \
 && grep -v '^delta-spark' /tmp/requirements.txt > /tmp/req.txt \
 && pip install --no-cache-dir -r /tmp/req.txt \
 && rm /tmp/requirements.txt /tmp/req.txt
COPY spark-defaults.conf /opt/spark/conf/spark-defaults.conf
ENV GX_ANALYTICS_ENABLED=false PYTHONPATH=/app
WORKDIR /app
USER spark
