"""
Evaluación Final Kafka - Actividades 3, 4 y 5
Spark Structured Streaming: consume el tópico de Bicing desde Kafka con un
esquema explícito y un checkpoint propio, elimina observaciones repetidas,
conserva la observación más reciente de cada estación y calcula:
  - Indicador 1: total de bicicletas disponibles
  - Indicador 2: porcentaje de ocupación = bicis / (bicis + espacios) * 100
Los indicadores se guardan en JSON (y CSV para Google Sheets) en cada micro-lote.
Compatible con Spark 2.4.0 (spark-sql-kafka-0-10_2.11:2.4.0).
"""
import os
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, from_json, row_number, desc, count, sum as sum_, round as round_,
    lit, current_timestamp, date_format
)
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, LongType
)

BROKER = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
TOPICO = os.getenv("KAFKA_TOPIC", "bicing_estaciones")
BASE = os.getenv("BASE_SALIDA", "/tmp/evaluacion_kafka")
CHECKPOINT = BASE + "/checkpoint_bicing"
OBSERVACIONES = BASE + "/observaciones"          # observaciones únicas acumuladas
RESULTADOS = BASE + "/resultados"

spark = (SparkSession.builder
         .master("local[1]")
         .appName("Bicing_Indicadores_NRT")
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")
spark.conf.set("spark.sql.session.timeZone", "America/Santiago")
spark.conf.set("spark.sql.parquet.compression.codec", "uncompressed")

# 1. Esquema explícito del JSON publicado por productor_citybikes.py
esquema = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", IntegerType()),
    StructField("num_docks_available", IntegerType()),
    StructField("last_reported", LongType()),
    StructField("fecha_captura", LongType()),
])

# 2. Lectura en streaming desde Kafka
entrada = (spark.readStream
           .format("kafka")
           .option("kafka.bootstrap.servers", BROKER)
           .option("subscribe", TOPICO)
           .option("startingOffsets", "earliest")
           .load())

estaciones = (entrada
              .select(from_json(col("value").cast("string"), esquema).alias("e"))
              .select("e.*")
              .filter(col("station_id").isNotNull()
                      & col("num_bikes_available").isNotNull()
                      & col("num_docks_available").isNotNull()))

# 3. Control de observaciones repetidas: la misma estación con el mismo
#    last_reported (consultada varias veces sin cambios) se procesa una sola vez.
unicas = estaciones.dropDuplicates(["station_id", "last_reported"])


def procesar_lote(lote, id_lote):
    filas = lote.count()
    print("\n========== Micro-lote %d | observaciones nuevas: %d ==========" % (id_lote, filas))
    if filas == 0:
        return

    # Acumula las observaciones únicas de todos los micro-lotes
    lote.write.mode("append").parquet(OBSERVACIONES)
    historico = spark.read.parquet(OBSERVACIONES)

    # 4. Última observación por estación (evita contar una estación varias veces)
    ventana = Window.partitionBy("station_id").orderBy(
        desc("last_reported"), desc("fecha_captura"))
    ultimas = (historico
               .withColumn("rn", row_number().over(ventana))
               .filter(col("rn") == 1)
               .drop("rn"))

    # 5. Indicadores calculados en Spark
    indicadores = (ultimas.agg(
        count("station_id").alias("estaciones_analizadas"),
        sum_("num_bikes_available").alias("total_bicicletas_disponibles"),
        sum_("num_docks_available").alias("total_espacios_libres"))
        .withColumn("porcentaje_ocupacion", round_(
            col("total_bicicletas_disponibles") * 100.0
            / (col("total_bicicletas_disponibles") + col("total_espacios_libres")), 2))
        .withColumn("fecha_calculo",
                    date_format(current_timestamp(), "yyyy-MM-dd HH:mm:ss"))
        .withColumn("micro_lote", lit(id_lote))
        .select("fecha_calculo", "estaciones_analizadas",
                "total_bicicletas_disponibles", "total_espacios_libres",
                "porcentaje_ocupacion", "micro_lote"))

    indicadores.cache()
    print("Observaciones unicas acumuladas:", historico.count())
    print("=== INDICADORES (ultima observacion por estacion) ===")
    indicadores.show(truncate=False)

    # 6. Resultados en JSON (y CSV para Google Sheets)
    indicadores.coalesce(1).write.mode("overwrite").json(RESULTADOS + "/indicadores_json")
    (indicadores.coalesce(1).write.mode("overwrite")
     .option("header", "true").csv(RESULTADOS + "/indicadores_csv"))
    indicadores.unpersist()


consulta = (unicas.writeStream
            .foreachBatch(procesar_lote)
            .option("checkpointLocation", CHECKPOINT)
            .trigger(processingTime="30 seconds")
            .start())

try:
    consulta.awaitTermination()
finally:
    if consulta.isActive:
        consulta.stop()
    spark.stop()
