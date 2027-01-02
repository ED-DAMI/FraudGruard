#!/usr/bin/env bash
# Lance le job Spark Streaming (paquet big-data/streaming).
#   bash scripts/stream.sh [options de cli.py]     ex. : bash scripts/stream.sh --help
set -euo pipefail
export MSYS_NO_PATHCONV=1            # Git Bash : ne pas transformer les chemins
cd "$(dirname "$0")/.."

SPARK_VERSION=$(grep '^SPARK_VERSION=' .env | cut -d= -f2 | tr -d '\r')
[[ -f big-data/streaming/__main__.py ]] || { echo "big-data/streaming introuvable" >&2; exit 1; }

echo "Démarrage de Kafka, HDFS, Spark et MongoDB"
docker compose up -d kafka kafka-init namenode datanode spark-master spark-worker mongodb

echo "Lancement du streaming (Ctrl+C pour arrêter)"
docker compose exec spark-master bash -c '
set -e
echo "import runpy; runpy.run_module(\"streaming\", run_name=\"__main__\", alter_sys=True)" > /tmp/run_streaming.py
PYTHONPATH=/opt/project/big-data exec /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 \
  --packages "org.apache.spark:spark-sql-kafka-0-10_2.12:$0" \
  --conf spark.jars.ivy=/tmp/.ivy2 \
  --conf spark.executorEnv.PYTHONPATH=/opt/project/big-data \
  /tmp/run_streaming.py "$@"
' "$SPARK_VERSION" "$@"