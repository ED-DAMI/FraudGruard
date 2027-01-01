#!/usr/bin/env bash
# Installe FraudGuard sur une machine : services, chargement HDFS, Parquet.
#   bash scripts/setup.sh           (peut être relancé sans risque)
#   bash scripts/setup.sh --force   (recharge le CSV et reconvertit)
set -euo pipefail
export MSYS_NO_PATHCONV=1            # Git Bash : ne pas transformer les chemins
cd "$(dirname "$0")/.."

FORCE="${1:-}"
CSV=data/paysim.csv
HDFS_CSV=/fraudguard/raw/paysim.csv
PARQUET=/fraudguard/parquet/transactions

erreur() { echo "ERREUR : $*" >&2; exit 1; }
hdfs_() { docker compose exec -T namenode hdfs "$@"; }

echo "1/4 Vérifications"
docker info >/dev/null 2>&1 || erreur "Docker n'est pas démarré."
[[ -f .env ]] || { cp .env.example .env; echo "  .env créé depuis .env.example"; }
[[ -f "$CSV" ]] || erreur "$CSV absent. Téléchargez PaySim depuis Kaggle et renommez-le."
[[ -f big-data/batch/csv_to_parquet.py ]] || erreur "big-data/batch/csv_to_parquet.py absent."

echo "2/4 Démarrage des services"
docker compose up -d --build

echo "3/4 Chargement dans HDFS"
for i in $(seq 1 30); do
  if hdfs_ dfsadmin -report 2>/dev/null | grep -q "Live datanodes (1)" &&
     hdfs_ dfsadmin -safemode get 2>/dev/null | grep -q "OFF"; then break; fi
  [[ $i -lt 30 ]] || erreur "HDFS indisponible : docker compose logs namenode datanode"
  sleep 5
done

taille_locale=$(wc -c < "$CSV" | tr -d ' ')
taille_hdfs=$(hdfs_ dfs -stat %b "$HDFS_CSV" 2>/dev/null | tr -d '\r' || true)
NOUVEAU=0
if [[ "$FORCE" == "--force" || "$taille_locale" != "$taille_hdfs" ]]; then
  hdfs_ dfs -mkdir -p /fraudguard/raw
  hdfs_ dfs -put -f /input/paysim.csv "$HDFS_CSV"
  NOUVEAU=1
else
  echo "  CSV déjà présent"
fi

echo "4/4 Conversion en Parquet"
if [[ $NOUVEAU -eq 1 ]] || ! hdfs_ dfs -test -e "$PARQUET/_SUCCESS"; then
  docker compose exec -T spark-master /opt/spark/bin/spark-submit \
    --master spark://spark-master:7077 /opt/project/big-data/batch/csv_to_parquet.py
else
  echo "  Parquet déjà présent"
fi

echo "Terminé. Interface HDFS : port NAMENODE_UI_PORT (9870 par défaut)."