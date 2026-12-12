#!/bin/bash
# Create or update every connector in connectors/*.json (idempotent: PUT /connectors/<name>/config).
set -euo pipefail
cd "$(dirname "$0")/.."
URL=${CONNECT_URL:-http://localhost:8083}
until curl -fs "$URL/connectors" >/dev/null; do echo "waiting for Kafka Connect..."; sleep 3; done
for f in connectors/*.json; do
  name=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['name'])" "$f")
  python3 -c "import json,sys;print(json.dumps(json.load(open(sys.argv[1]))['config']))" "$f" \
    | curl -fsS -X PUT -H "Content-Type: application/json" --data @- "$URL/connectors/$name/config" >/dev/null
  echo "registered $name"
done
sleep 3
for f in connectors/*.json; do
  name=$(python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['name'])" "$f")
  echo "$name: $(curl -fs "$URL/connectors/$name/status" | python3 -c 'import json,sys;s=json.load(sys.stdin);print(s["connector"]["state"], [t["state"] for t in s["tasks"]])')"
done
