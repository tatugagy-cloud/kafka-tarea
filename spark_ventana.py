"""Actividad 3 - Script B: temperatura media por sensor con ventana deslizante.
Ventana de 30 s que se actualiza cada 10 s, usando el timestamp del mensaje como tiempo del evento.
Watermark de 30 segundos, outputMode update.
"""
import os
from pathlib import Path

HADOOP_HOME = Path(__file__).resolve().parent / ".spark"
if (HADOOP_HOME / "bin" / "winutils.exe").is_file():
    os.environ["HADOOP_HOME"] = str(HADOOP_HOME)
    os.environ.setdefault("hadoop.home.dir", str(HADOOP_HOME))
    os.environ["PATH"] = str(HADOOP_HOME / "bin") + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as sround, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("VentanaTemperaturaMedia")
    .master("local[*]")
    .config("spark.driver.host", "127.0.0.1")
    .config("spark.driver.bindAddress", "127.0.0.1")
    .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0")
    .config("spark.sql.shuffle.partitions", "2")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

esquema = StructType([
    StructField("sensor_id", StringType()),
    StructField("temperatura", DoubleType()),
    StructField("timestamp", StringType()),
])

crudo = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", "localhost:9092")
    .option("subscribe", "alertas-criticas")
    .option("startingOffsets", "latest")
    .load()
)

datos = (
    crudo.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
    .withColumn("tiempo_evento", to_timestamp(col("timestamp")))
)

resultado = (
    datos.withWatermark("tiempo_evento", "30 seconds")
    .groupBy(window(col("tiempo_evento"), "30 seconds", "10 seconds"), col("sensor_id"))
    .agg(sround(avg("temperatura"), 2).alias("temp_media"))
)

consulta = (
    resultado.writeStream.outputMode("update")
    .format("console")
    .option("truncate", False)
    .start()
)
consulta.awaitTermination()
