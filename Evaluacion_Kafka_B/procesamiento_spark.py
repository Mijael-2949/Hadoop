import os
import sys

from pyspark.sql import SparkSession, Window

from pyspark.sql.functions import (
    col,
    from_json,
    row_number,
    count,
    when,
    lit,
    sum as sum_,
    round as round_,
    current_timestamp,
    date_format,
    coalesce
)

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    LongType
)

TOPICO = os.environ["KAFKA_TOPIC"]

BROKER = os.getenv(
    "KAFKA_BOOTSTRAP_SPARK",
    "kafka:9092"
)

EVENTOS = "/tmp/eventos_" + TOPICO
CHECKPOINT = "/tmp/checkpoint_" + TOPICO
SALIDA = "/tmp/analitica_" + TOPICO

ESQUEMA = StructType([
    StructField("station_id", StringType()),
    StructField("num_bikes_available", LongType()),
    StructField("num_docks_available", LongType()),
    StructField("last_reported", LongType()),
    StructField("fecha_captura", LongType())
])


def validar(df):

    return df.filter(
        col("station_id").isNotNull() &
        col("num_bikes_available").isNotNull() &
        col("num_docks_available").isNotNull() &
        col("last_reported").isNotNull() &
        (col("num_bikes_available") >= 0) &
        (col("num_docks_available") >= 0)
    )


def streaming(spark):

    entrada = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", BROKER)
        .option("subscribe", TOPICO)
        .option("startingOffsets", "earliest")
        .load()
    )

    datos = (
        entrada
        .select(
            from_json(
                col("value").cast("string"),
                ESQUEMA
            ).alias("datos")
        )
        .select("datos.*")
    )

    consulta = (
        validar(datos)
        .writeStream
        .format("json")
        .outputMode("append")
        .option("path", EVENTOS)
        .option("checkpointLocation", CHECKPOINT)
        .start()
    )

    print("STREAMING INICIADO")
    print("TOPICO: " + TOPICO)
    print("CHECKPOINT: " + CHECKPOINT)

    try:

        while consulta.isActive:

            consulta.awaitTermination(15)

            progreso = consulta.lastProgress

            if progreso:
                print("PROGRESO STREAMING:")
                print(progreso)
                sys.stdout.flush()

    finally:

        if consulta.isActive:
            consulta.stop()


def indicadores(spark):

    datos = spark.read.schema(ESQUEMA).json(EVENTOS)

    validos = validar(datos)

    ventana = Window.partitionBy("station_id").orderBy(
        col("last_reported").desc(),
        col("fecha_captura").desc(),
        col("num_bikes_available").desc(),
        col("num_docks_available").desc()
    )

    ultimas = (
        validos
        .withColumn("fila", row_number().over(ventana))
        .filter(col("fila") == 1)
        .drop("fila")
    )

    resultado = ultimas.agg(

        count("station_id").alias("total_estaciones"),

        coalesce(
            sum_(
                when(
                    col("num_bikes_available") == 0, 1
                ).otherwise(0)
            ),
            lit(0)
        ).alias("estaciones_sin_bicicletas"),

        coalesce(
            sum_(
                when(
                    col("num_bikes_available") > 0, 1
                ).otherwise(0)
            ),
            lit(0)
        ).alias("estaciones_con_bicicletas")

    )

    resultado = resultado.withColumn(
        "porcentaje_estaciones_sin_bicicletas",
        when(
            col("total_estaciones") > 0,
            round_(
                col("estaciones_sin_bicicletas") *
                100.0 / col("total_estaciones"),
                2
            )
        ).otherwise(lit(None).cast("double"))
    )

    fecha = spark.sql(
        "SELECT date_format(current_timestamp(), "
        "'yyyy-MM-dd HH:mm:ss') AS fecha"
    ).first()["fecha"]

    resultado = resultado.withColumn(
        "fecha_calculo",
        lit(fecha)
    )

    resultado = resultado.select(
        "fecha_calculo",
        "total_estaciones",
        "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas",
        "porcentaje_estaciones_sin_bicicletas"
    )

    resultado = resultado.cache()
    resultado.count()

    comparacion = (
        resultado.select(
            lit("Sin bicicletas").alias("tipo"),
            col("estaciones_sin_bicicletas").alias("cantidad")
        )
        .union(
            resultado.select(
                lit("Con bicicletas").alias("tipo"),
                col("estaciones_con_bicicletas").alias("cantidad")
            )
        )
    )

    print("====================================")
    print("INDICADORES FORMA B")
    print("====================================")

    resultado.show(truncate=False, vertical=True)

    print("COMPARACION DE ESTACIONES")

    comparacion.show(truncate=False)

    print("Observaciones validas: " + str(validos.count()))
    print("Estaciones unicas: " + str(ultimas.count()))

    (
        resultado.coalesce(1)
        .write.mode("overwrite")
        .json(SALIDA + "/indicadores_json")
    )

    (
        resultado.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(SALIDA + "/indicadores_csv")
    )

    (
        comparacion.coalesce(1)
        .write.mode("overwrite")
        .option("header", "true")
        .csv(SALIDA + "/comparacion_csv")
    )

    print("RESULTADOS GENERADOS")
    print(SALIDA)


if __name__ == "__main__":

    modo = sys.argv[1] if len(sys.argv) > 1 else ""

    spark = (
        SparkSession.builder
        .master("local[1]")
        .appName("Bicing_Forma_B_" + modo)
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    spark.conf.set("spark.sql.jsonGenerator.ignoreNullFields", "false")

    try:

        if modo == "streaming":
            streaming(spark)

        elif modo == "indicadores":
            indicadores(spark)

        else:
            print("Usar streaming o indicadores")

    finally:
        spark.stop()
