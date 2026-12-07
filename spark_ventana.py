"""Actividad 3 - Script B: temperatura media por sensor con ventana deslizante.

Ventana de 30 segundos que se actualiza cada 10 segundos, usando el timestamp
del mensaje como tiempo del evento, con watermark de 30 segundos.

Ejecutar:
  python spark_ventana.py   (el conector de Kafka se elige solo segun la version de PySpark)
"""
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as sround, to_timestamp, window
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
    SparkSession.builder.appName("ventana_sensores")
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
    .withColumn("ts", to_timestamp(col("timestamp"), "yyyy-MM-dd HH:mm:ss"))
)

medias = (
    datos.withWatermark("ts", "30 seconds")
    .groupBy(window(col("ts"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))
    .select("window", "sensor_id", "temp_media")
)

query = (
    medias.writeStream.outputMode("update")
    .format("console")
    .option("truncate", "false")
    .start()
)
query.awaitTermination()
