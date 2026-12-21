from pyspark.sql import functions as F

from spark_session import get_spark

from schemas import (
    orders_schema,
    resto_schema,
    distance_band
)

import time
import json


# ==========================================================
# PARTIE 5 : PIPELINE DE PRODUCTION - SILVER
# ==========================================================


# ==========================================================
# 1. Creation de la SparkSession
# ==========================================================

spark = get_spark("FastFood-Part5-Silver")

spark.sparkContext.setLogLevel("WARN")


print("\n========================================")
print("FASTFOOD.MA - PIPELINE SILVER")
print("========================================")

print("Version Spark :", spark.version)

print("Master :", spark.sparkContext.master)

print("========================================\n")


# ==========================================================
# 2. Lecture des donnees depuis Kafka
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


print("Connexion Kafka initialisée.")


# ==========================================================
# 3. Conversion des messages JSON
# ==========================================================

orders = (

    kafka_df

    .select(

        F.col("partition"),

        F.col("offset"),

        F.col("timestamp").alias(
            "kafka_timestamp"
        ),

        F.from_json(

            F.col("value").cast("string"),

            orders_schema

        ).alias("data")

    )

    .select(

        "partition",

        "offset",

        "kafka_timestamp",

        "data.*"

    )

    .withColumn(

        "event_time",

        F.to_timestamp("event_time")

    )

)


print("\n===== SCHEMA INITIAL =====")

orders.printSchema()


# ==========================================================
# 4. Nettoyage des donnees
# ==========================================================

clean_orders = (

    orders

    .dropna(

        subset=[

            "order_id",

            "restaurant_id",

            "customer_id",

            "city",

            "status",

            "event_time"

        ]

    )

    .filter(

        F.col("amount_mad") > 0

    )

    .filter(

        F.col("distance_km") >= 0

    )

    .filter(

        F.col("items_count") > 0

    )

    .filter(

        F.col("status").isin(

            "CREATED",

            "PICKED_UP",

            "DELIVERED",

            "CANCELLED"

        )

    )

)


print("Nettoyage configure.")


# ==========================================================
# 5. Watermark et dedoublonnage
# ==========================================================

deduplicated = (

    clean_orders

    .withWatermark(

        "event_time",

        "10 minutes"

    )

    .dropDuplicates([

        "order_id",

        "status"

    ])

)


print("Watermark configure : 10 minutes")

print("Dedoublonnage : order_id + status")


# ==========================================================
# 6. Lecture du referentiel restaurants
# ==========================================================

restaurants = (

    spark.read

    .schema(resto_schema)

    .json(

        "s3a://lake/bronze/ref/restaurants.json"

    )

    .select(

        "restaurant_id",

        F.col("name").alias(

            "restaurant_name"

        ),

        F.col("city").alias(

            "restaurant_city"

        ),

        "category",

        "latitude",

        "longitude"

    )

    .cache()

)


print("\n===== REFERENTIEL RESTAURANTS =====")

restaurants.show(5, False)


print(

    "Nombre de restaurants :",

    restaurants.count()

)


# ==========================================================
# 7. Verification des identifiants restaurants
# ==========================================================

invalid_restaurants = (

    restaurants

    .groupBy("restaurant_id")

    .count()

    .filter(

        "count > 1 OR restaurant_id IS NULL"

    )

)


if invalid_restaurants.take(1):

    raise ValueError(

        "Identifiants restaurants invalides"

    )


# ==========================================================
# 8. Jointure Stream-Static
# ==========================================================

enriched = (

    deduplicated

    .join(

        F.broadcast(restaurants),

        on="restaurant_id",

        how="left"

    )

)


print("Jointure Stream-Static configuree.")


# ==========================================================
# 9. Ajout de distance_band
# ==========================================================

enriched = enriched.withColumn(

    "distance_band",

    distance_band(

        F.col("distance_km")

    )

)


# ==========================================================
# 10. Ajout de la date de partitionnement
# ==========================================================

enriched = enriched.withColumn(

    "date",

    F.to_date("event_time")

)


print("\n===== SCHEMA FINAL SILVER =====")

enriched.printSchema()


# ==========================================================
# 11. Sauvegarde Silver au format Parquet
# ==========================================================

query_silver = (

    enriched.writeStream

    .queryName("silver_orders_clean")

    .format("parquet")

    .outputMode("append")

    .partitionBy(

        "city",

        "date"

    )

    .option(

        "path",

        "s3a://lake/silver/orders_clean/"

    )

    .option(

        "checkpointLocation",

        "s3a://lake/checkpoints/silver/"

    )

    .trigger(

        processingTime="10 seconds"

    )

    .start()

)


print("\n========================================")
print("PIPELINE SILVER DEMARRE")
print("========================================")

print("Format : PARQUET")

print("Partitionnement : city / date")

print("Destination : lake/silver/orders_clean/")

print("Checkpoint : lake/checkpoints/silver/")

print("Query ID :", query_silver.id)

print("========================================\n")


# ==========================================================
# 12. Surveillance des offsets et du watermark
# ==========================================================

last_batch = -1


try:

    while query_silver.isActive:

        progress = query_silver.lastProgress


        if progress and progress["batchId"] != last_batch:

            last_batch = progress["batchId"]

            print("\n========================================")
            print("INFORMATIONS DU MICRO-BATCH SILVER")
            print("========================================")

            print(

                "Batch ID :",

                progress["batchId"]

            )

            print(

                "Nombre de lignes recues :",

                progress["numInputRows"]

            )

            print(

                "Debit entree :",

                round(

                    progress["inputRowsPerSecond"],

                    2

                )

            )

            print(

                "Debit traitement :",

                round(

                    progress["processedRowsPerSecond"],

                    2

                )

            )


            # Informations Watermark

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

                "Watermark :",

                event_time.get("watermark")

            )


            # Informations Kafka

            for source in progress.get(

                "sources",

                []

            ):

                print("\n===== OFFSETS KAFKA =====")

                print(

                    "Start Offset :",

                    json.dumps(

                        source.get("startOffset"),

                        indent=2

                    )

                )

                print(

                    "End Offset :",

                    json.dumps(

                        source.get("endOffset"),

                        indent=2

                    )

                )

                print(

                    "Latest Offset :",

                    json.dumps(

                        source.get("latestOffset"),

                        indent=2

                    )

                )


            # Informations dedoublonnage

            for operator in progress.get(

                "stateOperators",

                []

            ):

                print("\n===== DEDOUBLONNAGE =====")

                print(

                    "Nombre de lignes dans l'etat :",

                    operator.get(

                        "numRowsTotal",

                        0

                    )

                )

                print(

                    "Nombre de lignes mises a jour :",

                    operator.get(

                        "numRowsUpdated",

                        0

                    )

                )

                print(

                    "Evenements rejetes par Watermark :",

                    operator.get(

                        "numRowsDroppedByWatermark",

                        0

                    )

                )

                metrics = operator.get(

                    "customMetrics",

                    {}

                )

                print(

                    "Doublons supprimes :",

                    metrics.get(

                        "numDroppedDuplicateRows",

                        "Non disponible"

                    )

                )


            print("========================================\n")


        time.sleep(3)


    if query_silver.exception():

        raise query_silver.exception()


# ==========================================================
# 13. Arret propre
# ==========================================================

except KeyboardInterrupt:

    print("\nArret demande par l'utilisateur.")


finally:

    if query_silver.isActive:

        query_silver.stop()

    spark.stop()

    print("Pipeline Silver arrete avec succes.")