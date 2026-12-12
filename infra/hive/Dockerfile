# Hive standalone metastore 3.1.3 (compatible with Spark 3.5's built-in Hive 2.3 client),
# PostgreSQL backend, S3A access to MinIO.
FROM apache/hive:3.1.3
USER root
# Hadoop 3.1.0 is bundled in this image: matching hadoop-aws and AWS SDK
ADD --chmod=644 https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/hive/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.1.0/hadoop-aws-3.1.0.jar /opt/hive/lib/
ADD --chmod=644 https://repo1.maven.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.11.271/aws-java-sdk-bundle-1.11.271.jar /opt/hive/lib/
COPY --chmod=644 hive-site.xml /opt/hive/conf/hive-site.xml
COPY --chmod=755 entrypoint.sh /sanpedro-entrypoint.sh
USER hive
ENTRYPOINT ["/sanpedro-entrypoint.sh"]
