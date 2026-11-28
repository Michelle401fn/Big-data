#!/usr/bin/env bash
# Exécute queries/sprint2.hql avec beeline dans le conteneur hive-server.
#
# Usage (depuis la racine du projet, Git Bash / WSL) :
#   ./queries/run_sprint2.sh                                   # valeurs par défaut ci-dessous
#   JOUR=2026-11-20 SEMAINE=2026-11-16 DATE_SCORE=2026-11-22 ./queries/run_sprint2.sh
#   ./queries/run_sprint2.sh > docs/resultats_sprint2.txt      # garder les résultats (capture pour le rapport)
set -euo pipefail
cd "$(dirname "$0")/.."

JOUR="${JOUR:-2026-11-20}"
DEBUT="${DEBUT:-2026-10-23}"
FIN="${FIN:-2026-11-21}"
SEMAINE="${SEMAINE:-2026-11-16}"
DATE_SCORE="${DATE_SCORE:-2026-11-22}"

# Le conteneur hive-server ne monte pas ./queries : on envoie le fichier par stdin.
docker exec -i hive-server beeline -u jdbc:hive2://localhost:10000 \
  --silent=true --outputformat=table \
  --hivevar "jour=${JOUR}" --hivevar "debut=${DEBUT}" --hivevar "fin=${FIN}" \
  --hivevar "semaine=${SEMAINE}" --hivevar "date_score=${DATE_SCORE}" \
  -f /dev/stdin < queries/sprint2.hql
