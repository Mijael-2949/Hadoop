# Evaluacion Kafka - Forma B

## Estudiante

Mijael Ortiz

Asignatura: Big Data - INACAP

## Objetivo

Procesar datos de Bicing Barcelona mediante Apache
Kafka y Spark Structured Streaming para identificar
estaciones sin bicicletas disponibles.

## Topico Kafka



- Particiones: 3
- Replicacion: 1

## Ejecucion

Configurar KAFKA_TOPIC con el nombre del topico
y KAFKA_BOOTSTRAP_HOST con el broker accesible.

Ejecutar productor_citybikes.py con Python.

Copiar procesamiento_spark.py al contenedor Spark.

Ejecutar con spark-submit en modo streaming,
utilizando el conector Kafka correspondiente.

Posteriormente ejecutar en modo indicadores.

## Indicadores

- Total de estaciones analizadas.
- Estaciones sin bicicletas.
- Estaciones con bicicletas.
- Porcentaje de estaciones sin bicicletas.

## Resultados

resultados/indicadores.json

## Dashboard Looker Studio

https://datastudio.google.com/s/lWkIEPijuB8

## Evidencias

- evidencias/kafka.png
- evidencias/spark.png
