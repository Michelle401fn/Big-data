FROM python:3.10-slim-bookworm
ARG SPARK_VERSION=3.5.1
ARG SCALA=2.12

RUN apt-get update \
 && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl procps tini \
 && rm -rf /var/lib/apt/lists/* \
 && ln -sfn "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java
ENV JAVA_HOME=/opt/java

COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir pyspark==${SPARK_VERSION} -r /tmp/requirements.txt

# pyspark (pip) contient une distribution Spark complète -> SPARK_HOME
ENV SPARK_HOME=/usr/local/lib/python3.10/site-packages/pyspark
ENV PATH="${SPARK_HOME}/bin:${SPARK_HOME}/sbin:${PATH}" PYSPARK_PYTHON=python3

# Connecteur Kafka pour Structured Streaming (pré-téléchargé)
RUN cd ${SPARK_HOME}/jars && M=https://repo1.maven.org/maven2 \
 && curl -fsSLO ${M}/org/apache/spark/spark-sql-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-sql-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar \
 && curl -fsSLO ${M}/org/apache/spark/spark-token-provider-kafka-0-10_${SCALA}/${SPARK_VERSION}/spark-token-provider-kafka-0-10_${SCALA}-${SPARK_VERSION}.jar \
 && curl -fsSLO ${M}/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar \
 && curl -fsSLO ${M}/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

WORKDIR /opt/telecombda
ENTRYPOINT ["/usr/bin/tini", "--"]