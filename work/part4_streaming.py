from pyspark.sql import functions as F

from spark_session import get_spark

from schemas import orders_schema

import time


# ==========================================================
# PARTIE 4 : STRUCTURED STREAMING DEPUIS KAFKA
# ==========================================================


# ==========================================================
# 1. Creation de la SparkSession
# ==========================================================

spark = get_spark("FastFood-Part4-Streaming")

spark.sparkContext.setLogLevel("WARN")


print("\n======================================")
print("FASTFOOD.MA - STRUCTURED STREAMING")
print("======================================")

print("Version Spark :", spark.version)

print("Master :", spark.sparkContext.master)

print("Application :", spark.sparkContext.appName)

print("======================================\n")


# ==========================================================
# 2. Lecture du topic Kafka
# ==========================================================

kafka_df = (

    spark.readStream

    .format("kafka")

    .option(
        "kafka.bootstrap.servers",
        "kafka:9092"
    )

    .option(
        "subscribe",
        "orders"
    )

    .option(
        "startingOffsets",
        "earliest"
    )

    .option(
        "maxOffsetsPerTrigger",
        6000
    )

    .option(
        "failOnDataLoss",
        "true"
    )

    .load()

)


print("\n===== SCHEMA KAFKA =====")

kafka_df.printSchema()


print(
    "Streaming actif :",
    kafka_df.isStreaming
)


# ==========================================================
# 3. Conversion du message Kafka en JSON
# ==========================================================

orders = (

    kafka_df

    .select(

        F.col("partition"),

        F.col("offset"),

        F.from_json(

            F.col("value").cast("string"),

            orders_schema

        ).alias("data")

    )

    .select(

        "partition",

        "offset",

        "data.*"

    )

    .withColumn(

        "event_time",

        F.to_timestamp(
            F.col("event_time")
        )

    )

)


print("\n===== SCHEMA DES COMMANDES =====")

orders.printSchema()


# ==========================================================
# 4. Affichage du flux brut dans la console
# ==========================================================

query_console = (

    orders.writeStream

    .queryName("console_orders")

    .format("console")

    .outputMode("append")

    .option("truncate", False)

    .option("numRows", 10)

    .option(

        "checkpointLocation",

        "s3a://lake/checkpoints/console_orders/"

    )

    .trigger(

        processingTime="10 seconds"

    )

    .start()

)


print("Requete console demarree.")


# ==========================================================
# 5. Sauvegarde des JSON bruts dans Bronze
# ==========================================================

bronze_df = kafka_df.selectExpr(

    "CAST(value AS STRING) AS value"

)


query_bronze = (

    bronze_df.writeStream

    .queryName("bronze_orders")

    .format("text")

    .outputMode("append")

    .option(

        "path",

        "s3a://lake/bronze/orders_raw/"

    )

    .option(

        "checkpointLocation",

        "s3a://lake/checkpoints/bronze_orders/"

    )

    .trigger(

        processingTime="10 seconds"

    )

    .start()

)


print("Requete Bronze demarree.")


# ==========================================================
# 6. Nombre de commandes par ville et statut
# ==========================================================

counts = (

    orders

    .filter(

        F.col("city").isNotNull()

        & F.col("status").isNotNull()

    )

    .groupBy(

        "city",

        "status"

    )

    .agg(

        F.count("*").alias(

            "nb_commandes"

        )

    )

)


query_counts = (

    counts.writeStream

    .queryName("counts_city_status")

    .format("console")

    .outputMode("complete")

    .option("truncate", False)

    .option("numRows", 20)

    .option(

        "checkpointLocation",

        "s3a://lake/checkpoints/counts_city_status/"

    )

    .trigger(

        processingTime="10 seconds"

    )

    .start()

)


print("Requete comptage demarree.")


# ==========================================================
# 7. Watermark de 10 minutes
# ==========================================================

watermark_df = (

    orders

    .filter(

        F.col("event_time").isNotNull()

        & F.col("city").isNotNull()

    )

    .withWatermark(

        "event_time",

        "10 minutes"

    )

    .groupBy(

        F.window(

            F.col("event_time"),

            "1 minute"

        ),

        F.col("city")

    )

    .agg(

        F.count("*").alias(

            "nb_evenements"

        )

    )

)


query_watermark = (

    watermark_df.writeStream

    .queryName("watermark_orders")

    .format("console")

    .outputMode("update")

    .option("truncate", False)

    .option("numRows", 20)

    .option(

        "checkpointLocation",

        "s3a://lake/checkpoints/watermark_orders/"

    )

    .trigger(

        processingTime="10 seconds"

    )

    .start()

)


print("Requete Watermark demarree.")


# ==========================================================
# 8. Liste des requetes actives
# ==========================================================

queries = [

    query_console,

    query_bronze,

    query_counts,

    query_watermark

]


print("\n======================================")
print("REQUETES STREAMING ACTIVES")
print("======================================")


for query in queries:

    print(

        "Nom :", query.name,

        "| ID :", query.id,

        "| Active :", query.isActive

    )


print("======================================")
print("Streaming en cours...")
print("CTRL+C pour arreter.")
print("======================================\n")


# ==========================================================
# 9. Surveillance des micro-batches
# ==========================================================

last_batch = -1


try:

    while True:

        # Verification des erreurs

        for query in queries:

            if query.exception():

                raise query.exception()


        # Recuperation des informations du watermark

        progress = query_watermark.lastProgress


        if progress and progress["batchId"] != last_batch:

            last_batch = progress["batchId"]

            print("\n======================================")
            print("INFORMATIONS DU WATERMARK")
            print("======================================")

            print(

                "Batch ID :",

                progress["batchId"]

            )

            print(

                "Nombre de lignes recues :",

                progress["numInputRows"]

            )

            print(

                "DebIT d'entree :",

                progress["inputRowsPerSecond"]

            )

            print(

                "Debit de traitement :",

                progress["processedRowsPerSecond"]

            )


            # Informations temporelles

            event_time = progress.get(

                "eventTime",

                {}

            )


            print(

                "Event Time minimum :",

                event_time.get("min")

            )

            print(

                "Event Time maximum :",

                event_time.get("max")

            )

            print(

                "Watermark actuel :",

                event_time.get("watermark")

            )


            # Evenements rejetes par le watermark

            for operator in progress.get(

                "stateOperators",

                []

            ):

                print(

                    "Evenements rejetes par Watermark :",

                    operator.get(

                        "numRowsDroppedByWatermark",

                        0

                    )

                )

                print(

                    "Nombre de lignes dans l'etat :",

                    operator.get(

                        "numRowsTotal",

                        0

                    )

                )


            print("======================================\n")


        time.sleep(5)


# ==========================================================
# 10. Arret propre des requetes
# ==========================================================

except KeyboardInterrupt:

    print("\nArret demande par l'utilisateur.")


finally:

    for query in queries:

        if query.isActive:

            print(

                "Arret de la requete :",

                query.name

            )

            query.stop()


    spark.stop()


    print("Streaming arrete avec succes.")