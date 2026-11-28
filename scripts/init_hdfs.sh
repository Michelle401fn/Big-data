#!/usr/bin/env bash
# Crée l'arborescence HDFS du cahier des charges et applique les politiques de stockage
set -e
echo ">> Attente de la sortie du safe mode HDFS..."
docker exec namenode hdfs dfsadmin -safemode wait

dirs=(/data/raw/cdr /data/raw/billing /data/landing/cdr
      /data/processed/cdr_aggregated /data/alerts
      /data/ml/churn_dataset /data/ml/raw /data/models
      /data/archive /data/checkpoints /user/hive/warehouse /tmp)
docker exec namenode hdfs dfs -mkdir -p "${dirs[@]}"
docker exec namenode hdfs dfs -chmod -R 777 /data /user/hive/warehouse /tmp

# Rétention chaud / tiède / froid (BF2)
docker exec namenode hdfs storagepolicies -setStoragePolicy -path /data/raw -policy HOT
docker exec namenode hdfs storagepolicies -setStoragePolicy -path /data/archive -policy WARM

docker exec namenode hdfs dfsadmin -report | grep "Live datanodes" || true
docker exec namenode hdfs dfs -ls -R /data
echo ">> HDFS initialisé."
