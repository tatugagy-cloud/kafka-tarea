"""Actividad 3 - Script A: conteo de alertas por sensor (Spark Structured Streaming).
Lee 'alertas-criticas' y muestra en consola, cada 5 segundos, cuantas alertas lleva cada sensor.
"""
import os
from pathlib import Path

HADOOP_HOME = Path(__file__).resolve().parent / ".spark"
if (HADOOP_HOME / "bin" / "winutils.exe").is_file():
    os.environ["HADOOP_HOME"] = str(HADOOP_HOME)
    os.environ.setdefault("hadoop.home.dir", str(HADOOP_HOME))
    os.environ["PATH"] = str(HADOOP_HOME / "bin") + os.pathsep + os.environ.get("PATH", "")

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

spark = (
    SparkSession.builder.appName("ConteoAlertasPorSensor")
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
    .option("startingOffsets", "earliest")
    .load()
)

datos = (
    crudo.selectExpr("CAST(value AS STRING) AS json")
    .select(from_json(col("json"), esquema).alias("d"))
    .select("d.*")
)

conteo = datos.groupBy("sensor_id").count()

consulta = (
    conteo.writeStream.outputMode("complete")
    .format("console")
    .option("truncate", False)
    .trigger(processingTime="5 seconds")
    .start()
)
consulta.awaitTermination()
