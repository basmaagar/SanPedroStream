#!/bin/bash
# Day-1 check: Kafka must refuse a client without identity, and accept the spark identity.
set -uo pipefail
cd "$(dirname "$0")/.."
set -a; . ./.env; set +a
K="docker compose exec -T kafka /opt/kafka/bin"
echo "1) client without credentials (must FAIL):"
if timeout 30 $K/kafka-topics.sh --bootstrap-server kafka:9092 --list >/dev/null 2>&1; then
  echo "   FAIL: anonymous client was accepted"; exit 1
else echo "   OK: refused"; fi
echo "2) spark identity listing topics (must succeed, sees only its topics):"
docker compose exec -T kafka bash -c "cat > /tmp/spark.properties <<P
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username=\"spark\" password=\"${KAFKA_SPARK_PASSWORD}\";
P
/opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --command-config /tmp/spark.properties --list; rm /tmp/spark.properties"
