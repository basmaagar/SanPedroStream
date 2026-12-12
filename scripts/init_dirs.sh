#!/bin/bash
# Spool directories shared with Kafka Connect (container user uid 1001 must write and delete there).
set -euo pipefail
cd "$(dirname "$0")/.."
for space in replay demo; do
  mkdir -p "data/spool/$space/in" "data/spool/$space/finished" "data/spool/$space/error"
done
chmod -R a+rwX data/spool
echo "Spool dirs ready: data/spool/{replay,demo}/{in,finished,error}"
