# ============================================================
#  TAREA 3 - Big Data UNAD
#  Procesamiento en Tiempo Real: Kafka + Spark Streaming
#  Simulacion de llegada de siniestros viales en tiempo real
#
#  Columnas basadas en el dataset real de Bogota:
#  CODIGO_ACCIDENTE, FECHA, HORA, GRAVEDAD (1-3),
#  CLASE, CODIGO_LOCALIDAD, DIRECCION
#
#  REQUISITO PREVIO:
#  pip install kafka-python
#
#  INSTRUCCIONES:
#  Terminal 1 (Zookeeper): bin/zookeeper-server-start.sh config/zookeeper.properties
#  Terminal 2 (Kafka):     bin/kafka-server-start.sh config/server.properties
#  Terminal 3 (Topic):     bin/kafka-topics.sh --create --topic siniestros-bogota \
#                          --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
#  Terminal 4 (Producer):  python streaming_siniestros.py producer
#  Terminal 5 (Consumer):  python streaming_siniestros.py consumer
# ============================================================

import sys
import json
import time
import random
from datetime import datetime

# ─────────────────────────────────────────
# CONFIGURACION GLOBAL
# ─────────────────────────────────────────
KAFKA_BROKER  = "localhost:9092"
KAFKA_TOPIC   = "siniestros-bogota"
INTERVALO_SEG = 1.0

# Valores reales del dataset de Bogota
CODIGOS_LOCALIDAD = {
    1: "Usaquen",      2: "Chapinero",    3: "Santa Fe",
    4: "San Cristobal",5: "Usme",         6: "Tunjuelito",
    7: "Bosa",         8: "Kennedy",      9: "Fontibon",
    10: "Engativa",    11: "Suba",        12: "Barrios Unidos",
    13: "Teusaquillo", 14: "Los Martires",15: "Antonio Narino",
    16: "Puente Aranda",17: "La Candelaria",18: "Rafael Uribe Uribe",
    19: "Ciudad Bolivar"
}

# Gravedad real del CSV: 1=Solo danos, 2=Con heridos, 3=Con muertos
GRAVEDADES       = [1, 2, 3]
PESOS_GRAVEDAD   = [0.60, 0.35, 0.05]

# Clases reales del dataset
CLASES = ["CHOQUE", "ATROPELLO", "VOLCAMIENTO",
          "CAIDA DE OCUPANTE", "INCENDIO", "OTRO"]
PESOS_CLASE = [0.55, 0.25, 0.10, 0.06, 0.02, 0.02]

GRAVEDAD_TEXTO = {1: "Solo danos", 2: "Con heridos", 3: "Con muertos"}

# ─────────────────────────────────────────
# GENERADOR DE DATOS (PRODUCER)
# ─────────────────────────────────────────
def generar_siniestro():
    """Genera un registro de siniestro vial simulado con estructura real."""
    ahora    = datetime.now()
    cod_loc  = random.choice(list(CODIGOS_LOCALIDAD.keys()))
    gravedad = random.choices(GRAVEDADES, weights=PESOS_GRAVEDAD)[0]
    return {
        "codigo_accidente": f"SIN-{random.randint(1000000, 9999999)}",
        "fecha":            ahora.strftime("%d/%m/%Y"),
        "hora":             ahora.strftime("%H:%M:%S"),
        "gravedad":         gravedad,
        "gravedad_texto":   GRAVEDAD_TEXTO[gravedad],
        "clase":            random.choices(CLASES, weights=PESOS_CLASE)[0],
        "codigo_localidad": cod_loc,
        "localidad_nombre": CODIGOS_LOCALIDAD[cod_loc],
        "direccion":        f"CL {random.randint(1,170)}-KR {random.randint(1,120)}",
        "timestamp":        ahora.isoformat()
    }

def ejecutar_producer():
    """Publica mensajes continuamente en el topic de Kafka."""
    from kafka import KafkaProducer

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BROKER,
        value_serializer=lambda v: json.dumps(v).encode("utf-8")
    )
    print(f"🚀 Producer iniciado → topic '{KAFKA_TOPIC}' en {KAFKA_BROKER}")
    print("   Presiona Ctrl+C para detener.\n")
    print(f"   {'#':<6} {'Timestamp':<22} {'Localidad':<20} {'Gravedad':<15} {'Clase'}")
    print("   " + "-"*80)

    enviados = 0
    try:
        while True:
            siniestro = generar_siniestro()
            producer.send(KAFKA_TOPIC, value=siniestro)
            enviados += 1
            print(f"   [{enviados:>5}] {siniestro['timestamp'][:19]:<22} "
                  f"{siniestro['localidad_nombre']:<20} "
                  f"{siniestro['gravedad_texto']:<15} "
                  f"{siniestro['clase']}")
            time.sleep(INTERVALO_SEG)
    except KeyboardInterrupt:
        print(f"\n⏹  Producer detenido. Total enviados: {enviados:,}")
    finally:
        producer.flush()
        producer.close()

# ─────────────────────────────────────────
# SPARK STREAMING CONSUMER
# ─────────────────────────────────────────
def ejecutar_consumer():
    """Consume el topic de Kafka y procesa eventos en tiempo real."""
    from pyspark.sql import SparkSession
    from pyspark.sql import functions as F
    from pyspark.sql.types import (
        StructType, StructField,
        StringType, IntegerType, DoubleType
    )

    # Esquema del mensaje JSON (igual al producer)
    schema = StructType([
        StructField("codigo_accidente",  StringType()),
        StructField("fecha",             StringType()),
        StructField("hora",              StringType()),
        StructField("gravedad",          IntegerType()),
        StructField("gravedad_texto",    StringType()),
        StructField("clase",             StringType()),
        StructField("codigo_localidad",  IntegerType()),
        StructField("localidad_nombre",  StringType()),
        StructField("direccion",         StringType()),
        StructField("timestamp",         StringType()),
    ])

    spark = SparkSession.builder \
        .appName("StreamingSiniestrosBogota") \
        .config("spark.jars.packages",
                "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.0") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")
    print("✅ Spark Streaming iniciado\n")

    # Leer stream desde Kafka
    df_stream = spark.readStream \
        .format("kafka") \
        .option("kafka.bootstrap.servers", KAFKA_BROKER) \
        .option("subscribe", KAFKA_TOPIC) \
        .option("startingOffsets", "latest") \
        .load()

    # Parsear JSON
    df_parsed = df_stream.select(
        F.from_json(
            F.col("value").cast("string"),
            schema
        ).alias("data")
    ).select("data.*") \
     .withColumn("event_time", F.to_timestamp("timestamp"))

    # ── ANALISIS 1: Conteo por localidad en ventana de 60s ──
    df_por_localidad = df_parsed \
        .withWatermark("event_time", "30 seconds") \
        .groupBy(
            F.window("event_time", "60 seconds", "30 seconds"),
            "localidad_nombre"
        ).agg(
            F.count("*").alias("total"),
            F.sum(F.when(F.col("gravedad") == 3, 1).otherwise(0)).alias("fatales"),
            F.sum(F.when(F.col("gravedad") == 2, 1).otherwise(0)).alias("heridos"),
            F.sum(F.when(F.col("gravedad") == 1, 1).otherwise(0)).alias("solo_danos")
        ).orderBy(F.desc("total"))

    # ── ANALISIS 2: Conteo total por gravedad (acumulado) ──
    df_por_gravedad = df_parsed \
        .groupBy("gravedad_texto") \
        .agg(F.count("*").alias("total")) \
        .orderBy(F.desc("total"))

    # ── ANALISIS 3: Alertas de accidentes fatales ──
    df_alertas = df_parsed \
        .filter(F.col("gravedad") == 3) \
        .select(
            "codigo_accidente",
            "timestamp",
            "localidad_nombre",
            "clase",
            "direccion"
        )

    # ── ANALISIS 4: Conteo por clase de accidente ──
    df_por_clase = df_parsed \
        .groupBy("clase") \
        .agg(F.count("*").alias("total")) \
        .orderBy(F.desc("total"))

    # Escribir en consola
    q1 = df_por_localidad.writeStream \
        .outputMode("update") \
        .format("console") \
        .option("truncate", False) \
        .option("numRows", 10) \
        .trigger(processingTime="15 seconds") \
        .queryName("AccidentesPorLocalidad") \
        .start()

    q2 = df_por_gravedad.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime="15 seconds") \
        .queryName("ConteoGravedad") \
        .start()

    q3 = df_alertas.writeStream \
        .outputMode("append") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime="15 seconds") \
        .queryName("AlertasFatales") \
        .start()

    q4 = df_por_clase.writeStream \
        .outputMode("complete") \
        .format("console") \
        .option("truncate", False) \
        .trigger(processingTime="15 seconds") \
        .queryName("ConteoClase") \
        .start()

    print("📡 Consumer activo — esperando eventos del topic 'siniestros-bogota'...")
    print("   Ventana: 60s | Deslizamiento: 30s | Trigger: cada 15s")
    print("   Presiona Ctrl+C para detener.\n")

    try:
        spark.streams.awaitAnyTermination()
    except KeyboardInterrupt:
        print("\n⏹  Streaming detenido.")
        for q in spark.streams.active:
            q.stop()
        spark.stop()

# ─────────────────────────────────────────
# PUNTO DE ENTRADA
# ─────────────────────────────────────────
if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in ("producer", "consumer"):
        print("Uso:")
        print("  python streaming_siniestros.py producer   <- genera datos")
        print("  python streaming_siniestros.py consumer   <- procesa con Spark")
        sys.exit(1)

    if sys.argv[1] == "producer":
        ejecutar_producer()
    else:
        ejecutar_consumer()
