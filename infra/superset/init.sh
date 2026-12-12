#!/bin/bash
set -euo pipefail
superset db upgrade
superset fab create-admin --username admin --firstname Admin --lastname SanPedro \
  --email admin@sanpedro.local --password "$SUPERSET_ADMIN_PASSWORD" || true
superset init
