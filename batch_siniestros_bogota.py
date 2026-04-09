# ============================================================
#  TAREA 3 - Big Data UNAD
#  Procesamiento Batch con Apache Spark
#  Dataset: Siniestros Viales Consolidados - Bogotá D.C.
#  Fuente: https://datosabiertos.bogota.gov.co/dataset/siniestros-viales-consolidados-bogota-d-c
#
#  Columnas reales del CSV:
#  CODIGO_ACCIDENTE, FECHA, HORA, GRAVEDAD, CLASE,
#  CHOQUE, OBJETO_FIJO, DIRECCION, CODIGO_LOCALIDAD, DISENO_LUGAR
#
#  Valores de GRAVEDAD:
#  1 = Solo daños  |  2 = Con heridos  |  3 = Con muertos  |  4 = Otro
# ============================================================

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType
import matplotlib.pyplot as plt
import matplotlib.ticker as mticker
import warnings
warnings.filterwarnings("ignore")

# ─────────────────────────────────────────
# 1. INICIAR SESIÓN DE SPARK
# ─────────────────────────────────────────
spark = SparkSession.builder \
    .appName("SiniestrosVialesBogota") \
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY") \
    .getOrCreate()

spark.sparkContext.setLogLevel("ERROR")
print("✅ SparkSession iniciada correctamente")

# ─────────────────────────────────────────
# 2. CARGAR EL DATASET
# ─────────────────────────────────────────
RUTA_CSV = "siniestros_bogota.csv"

df_raw = spark.read.csv(
    RUTA_CSV,
    header=True,
    inferSchema=True,
    encoding="UTF-8"
)

print(f"\n📦 Registros cargados: {df_raw.count():,}")
print(f"📋 Columnas: {df_raw.columns}")
df_raw.printSchema()
df_raw.show(5, truncate=False)

# ─────────────────────────────────────────
# 3. LIMPIEZA Y TRANSFORMACIÓN
# ─────────────────────────────────────────
print("\n🔧 Iniciando limpieza de datos...")

df = df_raw.dropna(how="all")

# 3.1 Estandarizar nombres de columnas a minúsculas
for col in df.columns:
    df = df.withColumnRenamed(col, col.strip().lower())

# Columnas ahora: codigo_accidente, fecha, hora, gravedad, clase,
#                 choque, objeto_fijo, direccion, codigo_localidad, diseno_lugar

# 3.2 Parsear fecha (formato dd/MM/yyyy en el CSV)
df = df.withColumn("fecha_dt",   F.to_date(F.col("fecha"), "dd/MM/yyyy"))
df = df.withColumn("anio",       F.year("fecha_dt"))
df = df.withColumn("mes",        F.month("fecha_dt"))
df = df.withColumn("dia_semana", F.dayofweek("fecha_dt"))  # 1=Dom, 2=Lun...7=Sab

# 3.3 Parsear hora (formato HH:mm:ss) -> extraer solo la hora
df = df.withColumn("hora_num", F.hour(F.to_timestamp(F.col("hora"), "HH:mm:ss")))

# 3.4 Mapear codigo de gravedad a texto legible
df = df.withColumn("gravedad_texto",
    F.when(F.col("gravedad") == 1, "Solo danos")
     .when(F.col("gravedad") == 2, "Con heridos")
     .when(F.col("gravedad") == 3, "Con muertos")
     .otherwise("Otro")
)

# 3.5 Mapear codigo de localidad a nombre
#     (basado en la codificacion oficial de Bogota)
df = df.withColumn("localidad_nombre",
    F.when(F.col("codigo_localidad") == 1,  "Usaquen")
     .when(F.col("codigo_localidad") == 2,  "Chapinero")
     .when(F.col("codigo_localidad") == 3,  "Santa Fe")
     .when(F.col("codigo_localidad") == 4,  "San Cristobal")
     .when(F.col("codigo_localidad") == 5,  "Usme")
     .when(F.col("codigo_localidad") == 6,  "Tunjuelito")
     .when(F.col("codigo_localidad") == 7,  "Bosa")
     .when(F.col("codigo_localidad") == 8,  "Kennedy")
     .when(F.col("codigo_localidad") == 9,  "Fontibon")
     .when(F.col("codigo_localidad") == 10, "Engativa")
     .when(F.col("codigo_localidad") == 11, "Suba")
     .when(F.col("codigo_localidad") == 12, "Barrios Unidos")
     .when(F.col("codigo_localidad") == 13, "Teusaquillo")
     .when(F.col("codigo_localidad") == 14, "Los Martires")
     .when(F.col("codigo_localidad") == 15, "Antonio Narino")
     .when(F.col("codigo_localidad") == 16, "Puente Aranda")
     .when(F.col("codigo_localidad") == 17, "La Candelaria")
     .when(F.col("codigo_localidad") == 18, "Rafael Uribe Uribe")
     .when(F.col("codigo_localidad") == 19, "Ciudad Bolivar")
     .when(F.col("codigo_localidad") == 20, "Sumapaz")
     .otherwise("Otra")
)

# 3.6 Eliminar duplicados por codigo de accidente
antes = df.count()
df = df.dropDuplicates(["codigo_accidente"])
despues = df.count()
print(f"   Duplicados eliminados: {antes - despues:,}")

# 3.7 Rellenar nulos en columnas texto
df = df.fillna({"clase": "DESCONOCIDO", "diseno_lugar": "DESCONOCIDO"})

df.cache()
print(f"✅ Registros limpios y en cache: {df.count():,}")

# ─────────────────────────────────────────
# 4. ANALISIS EXPLORATORIO (EDA) CON DataFrames
# ─────────────────────────────────────────
print("\n📊 === ANALISIS EXPLORATORIO DE DATOS ===\n")

# 4.1 Distribucion por gravedad
print("── Accidentes por gravedad ──")
df_gravedad = df.groupBy("gravedad_texto") \
                .agg(F.count("*").alias("total")) \
                .orderBy(F.desc("total"))
df_gravedad.show(truncate=False)

# 4.2 Top 10 localidades con mas accidentes
print("── Top 10 localidades mas accidentadas ──")
df_localidad = df.groupBy("localidad_nombre") \
                 .agg(F.count("*").alias("total")) \
                 .orderBy(F.desc("total")) \
                 .limit(10)
df_localidad.show(truncate=False)

# 4.3 Accidentes por hora del dia
print("── Accidentes por hora del dia ──")
df_hora = df.groupBy("hora_num") \
            .agg(F.count("*").alias("total")) \
            .orderBy("hora_num")
df_hora.show(24, truncate=False)

# 4.4 Tendencia anual
print("── Accidentes por anio ──")
df_anio = df.groupBy("anio") \
            .agg(F.count("*").alias("total")) \
            .orderBy("anio")
df_anio.show(truncate=False)

# 4.5 Tipo de accidente mas frecuente
print("── Clase de accidente mas frecuente ──")
df_clase = df.groupBy("clase") \
             .agg(F.count("*").alias("total")) \
             .orderBy(F.desc("total"))
df_clase.show(10, truncate=False)

# 4.6 Accidentes por dia de la semana
print("── Accidentes por dia de la semana ──")
df_dia = df.withColumn("dia_nombre",
    F.when(F.col("dia_semana") == 1, "Domingo")
     .when(F.col("dia_semana") == 2, "Lunes")
     .when(F.col("dia_semana") == 3, "Martes")
     .when(F.col("dia_semana") == 4, "Miercoles")
     .when(F.col("dia_semana") == 5, "Jueves")
     .when(F.col("dia_semana") == 6, "Viernes")
     .otherwise("Sabado")
).groupBy("dia_semana", "dia_nombre") \
 .agg(F.count("*").alias("total")) \
 .orderBy("dia_semana")
df_dia.show(truncate=False)

# ─────────────────────────────────────────
# 5. ANALISIS CON RDDs
# ─────────────────────────────────────────
print("\n🔵 === ANALISIS CON RDDs ===\n")

rdd = df.rdd

# 5.1 Contar accidentes con muertos usando filter
rdd_fatales = rdd.filter(lambda row: row["gravedad"] == 3)
total_fatales = rdd_fatales.count()
print(f"   Accidentes con muertos (gravedad=3): {total_fatales:,}")

# 5.2 Top 5 localidades usando map + reduceByKey
rdd_loc = rdd.map(lambda row: (str(row["localidad_nombre"]), 1)) \
             .reduceByKey(lambda a, b: a + b) \
             .sortBy(lambda x: x[1], ascending=False)
print("\n   Top 5 localidades (RDD reduceByKey):")
for loc, cnt in rdd_loc.take(5):
    print(f"   {loc:<25} {cnt:>7,} accidentes")

# 5.3 Porcentaje de accidentes fatales por localidad
rdd_fatal_loc = rdd.map(lambda row: (
    str(row["localidad_nombre"]),
    (1 if row["gravedad"] == 3 else 0, 1)
)).reduceByKey(lambda a, b: (a[0]+b[0], a[1]+b[1])) \
  .mapValues(lambda v: round(v[0] / v[1] * 100, 2)) \
  .sortBy(lambda x: x[1], ascending=False)

print("\n   % accidentes fatales por localidad (RDD map+reduce):")
for loc, pct in rdd_fatal_loc.take(10):
    print(f"   {loc:<25} {pct:>5}%")

# ─────────────────────────────────────────
# 6. VISUALIZACIONES
# ─────────────────────────────────────────
print("\n📈 Generando visualizaciones...")

fig, axes = plt.subplots(2, 3, figsize=(18, 11))
fig.suptitle("Analisis de Siniestros Viales - Bogota D.C. (2015-2024)",
             fontsize=15, fontweight="bold")

COLOR_ROJO    = "#E63946"
COLOR_AZUL    = "#457B9D"
COLOR_NARANJA = "#F4A261"

# Grafico 1: Accidentes por hora
ax1 = axes[0, 0]
datos_hora = df_hora.toPandas()
ax1.bar(datos_hora["hora_num"], datos_hora["total"],
        color=COLOR_ROJO, alpha=0.85)
ax1.set_title("Accidentes por hora del dia", fontweight="bold")
ax1.set_xlabel("Hora")
ax1.set_ylabel("Accidentes")
ax1.set_xticks(range(0, 24))
ax1.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
ax1.grid(axis="y", alpha=0.3)

# Grafico 2: Top 10 localidades
ax2 = axes[0, 1]
datos_loc = df_localidad.toPandas()
ax2.barh(datos_loc["localidad_nombre"][::-1],
         datos_loc["total"][::-1],
         color=COLOR_AZUL, alpha=0.85)
ax2.set_title("Top 10 localidades mas accidentadas", fontweight="bold")
ax2.set_xlabel("Accidentes")
ax2.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
ax2.grid(axis="x", alpha=0.3)

# Grafico 3: Tendencia anual
ax3 = axes[0, 2]
datos_anio = df_anio.toPandas()
datos_anio = datos_anio[datos_anio["anio"].between(2015, 2024)]
ax3.plot(datos_anio["anio"], datos_anio["total"],
         marker="o", color=COLOR_ROJO, linewidth=2.5, markersize=8)
ax3.fill_between(datos_anio["anio"], datos_anio["total"],
                 alpha=0.15, color=COLOR_ROJO)
ax3.set_title("Tendencia anual de accidentes", fontweight="bold")
ax3.set_xlabel("Anio")
ax3.set_ylabel("Accidentes")
ax3.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
ax3.grid(alpha=0.3)

# Grafico 4: Distribucion por gravedad
ax4 = axes[1, 0]
datos_grav = df_gravedad.toPandas()
colores = [COLOR_NARANJA, COLOR_ROJO, "#2A9D8F", "#264653"]
ax4.pie(datos_grav["total"],
        labels=datos_grav["gravedad_texto"],
        autopct="%1.1f%%",
        colors=colores[:len(datos_grav)],
        startangle=90)
ax4.set_title("Distribucion por gravedad", fontweight="bold")

# Grafico 5: Accidentes por dia de la semana
ax5 = axes[1, 1]
datos_dia = df_dia.toPandas().sort_values("dia_semana")
ax5.bar(datos_dia["dia_nombre"], datos_dia["total"],
        color=COLOR_AZUL, alpha=0.85)
ax5.set_title("Accidentes por dia de la semana", fontweight="bold")
ax5.set_xlabel("Dia")
ax5.set_ylabel("Accidentes")
ax5.tick_params(axis="x", rotation=30)
ax5.yaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
ax5.grid(axis="y", alpha=0.3)

# Grafico 6: Clases de accidente
ax6 = axes[1, 2]
datos_clase = df_clase.toPandas().head(6)
ax6.barh(datos_clase["clase"][::-1], datos_clase["total"][::-1],
         color=COLOR_NARANJA, alpha=0.85)
ax6.set_title("Tipos de accidente mas frecuentes", fontweight="bold")
ax6.set_xlabel("Accidentes")
ax6.xaxis.set_major_formatter(mticker.FuncFormatter(lambda x, _: f"{int(x):,}"))
ax6.grid(axis="x", alpha=0.3)

plt.tight_layout()
plt.savefig("visualizacion_siniestros_bogota.png", dpi=150, bbox_inches="tight")
print("✅ Visualizacion guardada: visualizacion_siniestros_bogota.png")
plt.show()

# ─────────────────────────────────────────
# 7. GUARDAR RESULTADO PROCESADO
# ─────────────────────────────────────────
df.write.mode("overwrite").parquet("siniestros_procesados.parquet")
print("\n✅ Dataset limpio guardado en Parquet")

spark.stop()
print("✅ Procesamiento batch completado.")
