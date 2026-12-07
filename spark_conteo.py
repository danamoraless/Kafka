"""Actividad 3 - Script A: conteo de mensajes por sensor.

Lee el topic 'sensores' con Spark Structured Streaming y muestra en consola
cuantos mensajes ha enviado cada sensor (outputMode complete).

Ejecutar:
  python spark_conteo.py   (el conector de Kafka se elige solo segun la version de PySpark)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

import pyspark

# El conector de Kafka debe coincidir con la version de Spark y de Scala:
# Spark 4.x usa Scala 2.13; Spark 3.x usa Scala 2.12.
_MAJOR = int(pyspark.__version__.split(".")[0])
KAFKA_PKG = (
    f"org.apache.spark:spark-sql-kafka-0-10_{'2.13' if _MAJOR >= 4 else '2.12'}"
    f":{pyspark.__version__}"
)

spark = (
    SparkSession.builder.appName("conteo_sensores")
    .config("spark.jars.packages", KAFKA_PKG)
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

raw = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "sensores")
    .option("startingOffsets", "latest")
    .load()
)

datos = (
    raw.selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), schema).alias("d"))
    .select("d.*")
)

conteo = datos.groupBy("sensor_id").count().orderBy("sensor_id")

query = (
    conteo.writeStream.outputMode("complete")
    .format("console")
    .option("truncate", "false")
    .start()
)
query.awaitTermination()
