from pyspark.sql import SparkSession


def main():
    # Inicializar sesión de Spark con soporte para HDFS
    spark = SparkSession.builder.appName("AlertasTermicasCadenaFrio").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    # 1. Lectura continua desde el topic de Kafka (solo ingesta en Python)
    kafka_stream_df = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "kafka:29092")
        .option("subscribe", "telemetria-sensores")
        .option("startingOffsets", "earliest")
        .load()
    )

    # 2. Registrar vista temporal para delegar toda la lógica a Spark SQL
    kafka_stream_df.createOrReplaceTempView("kafka_raw")

    # 3. Lógica de negocio 100% declarativa en SQL:
    #    - Convierte el binario 'value' a STRING
    #    - Parsea el JSON con esquema DDL explícito usando from_json()
    #    - Filtra rupturas de cadena de frío (temperatura_c > 8.0)
    alertas_sql_df = spark.sql("""
        WITH eventos_parseados AS (
            SELECT
                CAST(timestamp AS TIMESTAMP) AS kafka_ingest_time,
                from_json(
                    CAST(value AS STRING),
                    'id_envio STRING, id_ruta STRING, temperatura_c DOUBLE, marca_tiempo TIMESTAMP'
                ) AS data
            FROM kafka_raw
        )
        SELECT
            data.id_envio,
            data.id_ruta,
            data.temperatura_c,
            data.marca_tiempo,
            kafka_ingest_time
        FROM eventos_parseados
        WHERE data.temperatura_c > 8.0
    """)

    # 4. Escritura en HDFS en formato Parquet con tolerancia a fallos (checkpointing)
    query = (
        alertas_sql_df.writeStream.outputMode("append")
        .format("parquet")
        .option("path", "hdfs://namenode:9000/datos/alertas_termicas/")
        .option(
            "checkpointLocation", "hdfs://namenode:9000/checkpoints/alertas_termicas/"
        )
        .trigger(processingTime="10 seconds")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
