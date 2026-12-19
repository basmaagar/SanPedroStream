#!/bin/bash
# Kafka ACL test: each identity can do its job and nothing else. Runs in the kafka-init image
# (Kafka tools + the SCRAM passwords of .env):
#   docker compose --profile core run --rm --no-deps -v ./scripts/check_kafka_acls.sh:/check.sh:ro --entrypoint bash kafka-init /check.sh
set -uo pipefail
K=/opt/kafka/bin
B=kafka:9092
FAILS=0

props() {  # props <user> <password> -> client config file
  local f="/tmp/$1.properties"
  cat > "$f" <<P
security.protocol=SASL_PLAINTEXT
sasl.mechanism=SCRAM-SHA-512
sasl.jaas.config=org.apache.kafka.common.security.scram.ScramLoginModule required username="$1" password="$2";
P
  echo "$f"
}
ADMIN=$(props admin "$KAFKA_ADMIN_PASSWORD")
SPARK=$(props spark "$KAFKA_SPARK_PASSWORD")
CONNECT=$(props connect "$KAFKA_CONNECT_PASSWORD")
EXPORTER=$(props exporter "$KAFKA_EXPORTER_PASSWORD")

check() {  # check "<label>" <expected: allowed|denied> <kind: read|write|list> <command...>
  # "allowed" needs a positive proof (message read, topic listed, write without error):
  # an empty output or a timeout counts as denied.
  local label=$1 expected=$2 kind=$3; shift 3
  local out rc; out=$("$@" 2>&1); rc=$?
  local got=denied
  case $kind in
    read)  echo "$out" | grep -qE "Processed a total of [1-9]" && got=allowed ;;
    list)  echo "$out" | grep -q "^ais.replay$" && got=allowed ;;
    write) [ $rc -eq 0 ] && ! echo "$out" | grep -qiE "error|exception|not authorized" && got=allowed ;;
  esac
  if [ "$got" = "$expected" ]; then echo "PASS  $label ($got)"
  else
    echo "FAIL  $label (expected $expected, got $got, exit $rc)"
    echo "$out" | grep -v "^\s*at " | tail -n 3 | sed 's/^/        /'
    FAILS=$((FAILS+1))
  fi
}

read_one() {  # read_one <config> <topic> <group>
  timeout 60 $K/kafka-console-consumer.sh --bootstrap-server $B --consumer.config "$1" --topic "$2" --group "$3" \
    --from-beginning --max-messages 1 --timeout-ms 20000
}
write_one() {  # write_one <config> <topic>
  echo '{"acl_test":"must be refused"}' | timeout 60 $K/kafka-console-producer.sh --bootstrap-server $B \
    --producer.config "$1" --topic "$2" --request-timeout-ms 10000 --max-block-ms 15000
}

echo "== Kafka ACLs =="
check "anonymous client lists topics"            denied  list  timeout 60 $K/kafka-topics.sh --bootstrap-server $B --list
check "admin lists topics (control)"             allowed list  timeout 60 $K/kafka-topics.sh --bootstrap-server $B --list --command-config "$ADMIN"
check "spark reads ais.replay (its own group)"   allowed read  read_one "$SPARK" ais.replay spark-kafka-acl-test
check "spark writes to ais.replay"               denied  write write_one "$SPARK" ais.replay
check "spark reads with a foreign group"         denied  read  read_one "$SPARK" ais.replay intruder-group
check "connect reads ais.replay"                 denied  read  read_one "$CONNECT" ais.replay sanpedro-connect
check "exporter reads ais.replay"                denied  read  read_one "$EXPORTER" ais.replay exporter-group
check "exporter writes to ais.demo"              denied  write write_one "$EXPORTER" ais.demo
rm -f /tmp/*.properties
echo "== $FAILS failure(s) =="
exit $FAILS
