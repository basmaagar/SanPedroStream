#!/bin/bash
# Render the broker config, format storage once (with the admin SCRAM user), then start.
set -euo pipefail
: "${KAFKA_ADMIN_PASSWORD:?missing}"
: "${KAFKA_CLUSTER_ID:=8EDVEJ3EQU2C1WdXofADjw}"   # fixed base64 UUID for the project

CONF=/tmp/server.properties
sed "s|__KAFKA_ADMIN_PASSWORD__|${KAFKA_ADMIN_PASSWORD}|g" /etc/sanpedro/server.properties.tmpl > "$CONF"

if [ ! -f /var/lib/kafka/data/meta.properties ]; then
  echo "Formatting storage with SCRAM user admin"
  /opt/kafka/bin/kafka-storage.sh format -t "$KAFKA_CLUSTER_ID" -c "$CONF" \
    --add-scram "SCRAM-SHA-512=[name=admin,password=${KAFKA_ADMIN_PASSWORD}]"
fi
exec /opt/kafka/bin/kafka-server-start.sh "$CONF"
