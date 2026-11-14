"""Vérifie que Spark (cluster) lit/écrit dans HDFS et voit le metastore Hive."""
from pyspark.sql import SparkSession

spark = SparkSession.builder.appName("smoke-test").enableHiveSupport().getOrCreate()
df = spark.range(1_000_000).selectExpr("id", "id % 10 AS bucket")
df.write.mode("overwrite").parquet("hdfs://namenode:9000/tmp/smoke")
res = spark.read.parquet("hdfs://namenode:9000/tmp/smoke").groupBy("bucket").count().orderBy("bucket")
res.show()
spark.sql("CREATE DATABASE IF NOT EXISTS telecom")
spark.sql("SHOW DATABASES").show()
spark.stop()