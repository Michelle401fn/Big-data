# Superset + pilote PyHive (protocole HiveServer2), pour lire les tables telecom.* via le Spark Thrift Server.
FROM apache/superset:4.0.2
USER root
RUN pip install --no-cache-dir "pyhive[hive_pure_sasl]==0.7.0"
USER superset
