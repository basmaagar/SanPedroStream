#!/bin/bash
# One-shot: SCRAM users, topics and least-privilege ACLs. Safe to re-run.
set -euo pipefail
B=kafka:9092
K=/opt/kafka/bin
ADMIN=/tmp/admin.properties
cat > "$ADMIN" <<EOF
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="admin" password="${KAFKA_ADMIN_PASSWORD}";
EOF

echo "Waiting for Kafka..."
until $K/kafka-topics.sh --bootstrap-server $B --command-config $ADMIN --list >/dev/null 2>&1; do sleep 3; done

# --- users -------------------------------------------------------------------
add_user() {
  $K/kafka-configs.sh --bootstrap-server $B --command-config $ADMIN --alter \
    --add-config "SCRAM-SHA-512=[password=$2]" --entity-type users --entity-name "$1"
}
add_user connect  "$KAFKA_CONNECT_PASSWORD"
add_user spark    "$KAFKA_SPARK_PASSWORD"
add_user exporter "$KAFKA_EXPORTER_PASSWORD"

# --- topics ------------------------------------------------------------------
topic() {  # name partitions configs...
  local name=$1 parts=$2; shift 2
  local cfg=(); for c in "$@"; do cfg+=(--config "$c"); done
  $K/kafka-topics.sh --bootstrap-server $B --command-config $ADMIN --create --if-not-exists \
    --topic "$name" --partitions "$parts" --replication-factor 1 "${cfg[@]}"
}
# Unlimited retention during the project only (purged after the defence, see cahier des charges 9.2)
topic ais.replay 3 retention.ms=-1 retention.bytes=-1 compression.type=lz4
topic ais.demo   3 retention.ms=-1 retention.bytes=-1 compression.type=lz4
topic port.zones.cdc 1 cleanup.policy=compact
# Kafka Connect internal topics, created here so Connect needs no Create permission
topic connect-configs 1 cleanup.policy=compact
topic connect-offsets 3 cleanup.policy=compact
topic connect-status  1 cleanup.policy=compact

# --- ACLs --------------------------------------------------------------------
acl() { $K/kafka-acls.sh --bootstrap-server $B --command-config $ADMIN --add --force "$@"; }

# Kafka Connect (SpoolDir + Debezium): write the data topics, own its internal topics and group
for t in ais.replay ais.demo port.zones.cdc; do
  acl --allow-principal User:connect --operation Write --operation Describe --topic "$t"
done
acl --allow-principal User:connect --operation Read --operation Write --operation Describe \
    --operation DescribeConfigs --topic connect- --resource-pattern-type prefixed
acl --allow-principal User:connect --operation Read --group sanpedro-connect

# Spark: read the data topics (offsets live in Spark checkpoints, not in a consumer group)
for t in ais.replay ais.demo port.zones.cdc; do
  acl --allow-principal User:spark --operation Read --operation Describe --topic "$t"
done
acl --allow-principal User:spark --operation Read --group spark-kafka- --resource-pattern-type prefixed

# Prometheus exporter: describe topics and cluster only (ingestion throughput)
acl --allow-principal User:exporter --operation Describe --operation DescribeConfigs --topic '*'
acl --allow-principal User:exporter --operation Describe --cluster

echo "Kafka init done."
$K/kafka-acls.sh --bootstrap-server $B --command-config $ADMIN --list
