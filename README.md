# Tarea 3 - Procesamiento de Datos con Apache Spark
**Curso:** Big Data - UNAD (Codigo: 202016911)
**Estudiante:** Victor Fco Correa Cardona

## Dataset
Siniestros Viales Consolidados - Bogota D.C. (2015-2024)
Fuente: https://datosabiertos.bogota.gov.co

## Archivos
- batch_siniestros_bogota.py  — Procesamiento batch con PySpark
- streaming_siniestros.py     — Procesamiento en tiempo real Kafka + Spark Streaming

## Ejecucion Batch
python3 batch_siniestros_bogota.py

## Ejecucion Streaming
python3 streaming_siniestros.py producer
python3 streaming_siniestros.py consumer
