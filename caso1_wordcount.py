"""Caso 1: Hola Spark Streaming (WordCount sobre un socket).

Uso (ver INSTRUCCIONES_CAPTURAS.txt):
    Terminal 1:  nc -lk 9999
    Terminal 2:  ~/Descargas/spark-standalone/.venv/bin/python caso1_wordcount.py

Escribe frases en la terminal 1 y mira el conteo en la terminal 2.
Detén el programa con Ctrl+C.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import explode, split

# Los workers de Spark usan el mismo Python que ejecuta este script
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
# Modo local: usar la interfaz loopback (evita el aviso con el hostname y la IP del equipo)
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")

HOST = "localhost"
PUERTO = int(sys.argv[1]) if len(sys.argv) > 1 else 9999

# local[2]: un hilo recibe del socket y otro procesa los micro-batches
spark = SparkSession \
    .builder \
    .appName("Streaming IABD WordCount") \
    .master("local[2]") \
    .config("spark.sql.shuffle.partitions", 2) \
    .config("spark.streaming.stopGracefullyOnShutdown", "true") \
    .getOrCreate()
spark.sparkContext.setLogLevel("ERROR")

# Creamos un flujo de escucha sobre netcat en localhost:9999
# En Spark Streaming, la lectura se realiza mediante readStream
lineasDF = spark.readStream \
    .format("socket") \
    .option("host", HOST) \
    .option("port", PUERTO) \
    .load()

# Leemos las líneas y las pasamos a palabras.
# Sobre ellas, realizamos la agrupación count (transformación con estado)
palabrasDF = lineasDF.select(explode(split(lineasDF.value, " ")).alias("palabra"))
cantidadDF = palabrasDF.groupBy("palabra").count()

# Mostramos las palabras por consola (sink)
# En Spark Streaming, la persistencia se realiza mediante writeStream
# y en vez de hacer un save, ahora utilizamos start
wordCountQuery = cantidadDF.writeStream \
    .queryName("Caso1WordCount") \
    .format("console") \
    .outputMode("complete") \
    .start()

print(f"\n>>> Escuchando en {HOST}:{PUERTO}. Escribe frases en la terminal de nc.")
print(">>> Interfaz web de Spark: http://localhost:4040   |   Ctrl+C para terminar\n")

# Dejamos Spark a la escucha
try:
    wordCountQuery.awaitTermination()
except KeyboardInterrupt:
    print("\n>>> Deteniendo la consulta...")
finally:
    wordCountQuery.stop()
    spark.stop()
    print(">>> Sesión cerrada.")
