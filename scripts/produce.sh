#!/usr/bin/env bash
# Envoie des transactions PaySim dans Kafka avec le producteur (big-data/producer).
#   bash scripts/produce.sh                 (100 transactions)
#   bash scripts/produce.sh --limit 10000
set -euo pipefail
cd "$(dirname "$0")/.."

[[ -f data/paysim.csv ]] || { echo "data/paysim.csv absent" >&2; exit 1; }
command -v uv >/dev/null || { echo "uv n'est pas installé" >&2; exit 1; }

PORT=$(grep '^KAFKA_PORT=' .env | cut -d= -f2 | tr -d '\r')
TOPIC=$(grep '^KAFKA_TOPIC=' .env | cut -d= -f2 | tr -d '\r')

docker compose up -d kafka kafka-init

ARGS=("$@")
[[ ${#ARGS[@]} -gt 0 ]] || ARGS=(--limit 100)

cd big-data
uv run --project .. --extra producer python -m producer ../data/paysim.csv \
  --bootstrap-servers "localhost:$PORT" \
  --topic "$TOPIC" \
  --speed 3600 \
  --event-time-anchor 2025-01-01T00:00:00Z \
  "${ARGS[@]}"