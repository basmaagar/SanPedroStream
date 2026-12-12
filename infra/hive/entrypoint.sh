#!/bin/bash
# Create the metastore schema on first start only, then run the metastore (thrift :9083).
set -euo pipefail
if ! /opt/hive/bin/schematool -dbType postgres -info >/dev/null 2>&1; then
  echo "Initialising metastore schema"
  /opt/hive/bin/schematool -dbType postgres -initSchema
fi
exec /opt/hive/bin/hive --service metastore
