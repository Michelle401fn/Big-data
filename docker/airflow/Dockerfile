# Airflow construit SUR l'image Spark du projet : on y retrouve Java, spark-submit et la config Hive/HDFS.
# Airflow vit dans son propre environnement virtuel pour ne pas toucher aux bibliothèques utilisées par Spark
# (numpy, pandas...). Le venv est ajouté à la FIN du PATH : "python3" reste celui de Spark.
FROM telecombda/spark:3.5.1

ARG AIRFLOW_VERSION=2.9.3
ARG PYTHON_VERSION=3.10

RUN python -m venv /opt/airflow-venv \
 && /opt/airflow-venv/bin/pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

ENV PATH="${PATH}:/opt/airflow-venv/bin"
