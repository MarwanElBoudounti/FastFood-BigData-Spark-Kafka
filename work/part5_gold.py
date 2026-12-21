from pyspark.sql import functions as F

from spark_session import get_spark


# ==========================================================
# PARTIE 5 : FENETRES TEMPORELLES ET DELTA LAKE
# ==========================================================

spark = get_spark("FastFood-Part5-Gold")

spark.sparkContext.setLogLevel("WARN")


print("\n========================================")
print("FASTFOOD.MA - PIPELINE GOLD")
print("========================================")

print("Version Spark :", spark.version)

print("Master :", spark.sparkContext.master)

print("========================================\n")


# ==========================================================
# 1. Configuration des chemins MinIO
# ==========================================================

SILVER_PATH = "s3a://lake/silver/orders_clean/"

GOLD_TUMBLING = "s3a://lake/gold/kpi_city_10min/"

GOLD_SLIDING = "s3a://lake/gold/annulations/"

GOLD_SESSION = "s3a://lake/gold/sessions/"

CHECKPOINT = "s3a://lake/checkpoints/"


# ==========================================================
# 2. Lecture du schema Silver
# ==========================================================

silver_batch = spark.read.parquet(SILVER_PATH)

silver_schema = silver_batch.schema


print("\n===== SCHEMA SILVER =====")

silver_batch.printSchema()


print(

    "Nombre total d'evenements Silver :",

    silver_batch.count()

)


print("\n===== PERIODE DES DONNEES =====")


silver_batch.agg(

    F.min("event_time").alias("date_min"),

    F.max("event_time").alias("date_max")

).show(truncate=False)


# ==========================================================
# 3. Lecture de Silver en Structured Streaming
# ==========================================================

orders = (

    spark.readStream

    .schema(silver_schema)

    .option("maxFilesPerTrigger", 100)

    .parquet(SILVER_PATH)

)


print("Streaming actif :", orders.isStreaming)


# ==========================================================
# 4. Selection des commandes finalisees
# ==========================================================

final_orders = (

    orders

    .filter(

        F.col("status").isin(

            "DELIVERED",

            "CANCELLED"

        )

    )

    .withWatermark(

        "event_time",

        "10 minutes"

    )

)


# ==========================================================
# 5. TUMBLING WINDOW - 10 MINUTES
# ==========================================================

print("\nConfiguration Tumbling Window...")


tumbling = (

    final_orders

    .groupBy(

        F.window(

            F.col("event_time"),

            "10 minutes"

        ),

        F.col("city")

    )

    .agg(

        F.count("*").alias(

            "nb_commandes"

        ),

        F.sum(

            F.when(

                F.col("status") == "DELIVERED",

                1

            ).otherwise(0)

        ).alias("nb_livraisons"),

        F.sum(

            F.when(

                F.col("status") == "CANCELLED",

                1

            ).otherwise(0)

        ).alias("nb_annulations"),

        F.sum(

            F.when(

                F.col("status") == "DELIVERED",

                F.col("amount_mad").cast(
                    "decimal(16,2)"
                )

            ).otherwise(0)

        ).alias("ca_mad")

    )

)


print("\n===== SCHEMA TUMBLING =====")

tumbling.printSchema()


# ==========================================================
# 6. SLIDING WINDOW - 10 MINUTES / PAS DE 5 MINUTES
# ==========================================================

print("\nConfiguration Sliding Window...")


sliding = (

    final_orders

    .groupBy(

        F.window(

            F.col("event_time"),

            "10 minutes",

            "5 minutes"

        ),

        F.col("city")

    )

    .agg(

        F.count("*").alias(

            "nb_commandes"

        ),

        F.sum(

            F.when(

                F.col("status") == "CANCELLED",

                1

            ).otherwise(0)

        ).alias("nb_annulations")

    )

    .withColumn(

        "taux_annulation",

        F.round(

            F.col("nb_annulations") * 100.0

            / F.col("nb_commandes"),

            2

        )

    )

)


print("\n===== SCHEMA SLIDING =====")

sliding.printSchema()


# ==========================================================
# 7. SESSION WINDOW - 5 MINUTES D'INACTIVITE
# ==========================================================

print("\nConfiguration Session Window...")


sessions = (

    orders

    .filter(

        F.col("courier_id").isNotNull()

    )

    .filter(

        F.col("status").isin(

            "PICKED_UP",

            "DELIVERED"

        )

    )

    .withWatermark(

        "event_time",

        "10 minutes"

    )

    .groupBy(

        F.col("city"),

        F.col("courier_id"),

        F.session_window(

            F.col("event_time"),

            "5 minutes"

        ).alias("session")

    )

    .agg(

        F.count("*").alias(

            "nb_activites"

        ),

        F.min("event_time").alias(

            "premiere_activite"

        ),

        F.max("event_time").alias(

            "derniere_activite"

        ),

        F.sum(

            F.when(

                F.col("status") == "DELIVERED",

                1

            ).otherwise(0)

        ).alias("nb_livraisons")

    )

    .withColumn(

        "duree_activite_secondes",

        F.col("derniere_activite").cast("long")

        - F.col("premiere_activite").cast("long")

    )

    .withColumn(

        "duree_activite_minutes",

        F.round(

            F.col("duree_activite_secondes") / 60.0,

            2

        )

    )

    .withColumn(

        "duree_session_minutes",

        F.round(

            (

                F.col("session.end").cast("long")

                - F.col("session.start").cast("long")

            ) / 60.0,

            2

        )

    )

)


print("\n===== SCHEMA SESSION =====")

sessions.printSchema()


# ==========================================================
# 8. SAUVEGARDE TUMBLING DANS DELTA LAKE
# ==========================================================

print("\n========================================")
print("ECRITURE TUMBLING - DELTA LAKE")
print("========================================")


query_tumbling = (

    tumbling.writeStream

    .queryName("gold_tumbling")

    .format("delta")

    .outputMode("append")

    .option(

        "checkpointLocation",

        CHECKPOINT + "gold_tumbling/"

    )

    .trigger(availableNow=True)

    .start(GOLD_TUMBLING)

)


query_tumbling.awaitTermination()


print("Tumbling Window terminee.")

print("Destination :", GOLD_TUMBLING)


for progress in query_tumbling.recentProgress:

    print(

        "Batch :",

        progress["batchId"],

        "| Evenements recus :",

        progress["numInputRows"],

        "| Watermark :",

        progress.get("eventTime", {}).get("watermark")

    )


# ==========================================================
# 9. SAUVEGARDE SLIDING EN PARQUET
# ==========================================================

print("\n========================================")
print("ECRITURE SLIDING WINDOW")
print("========================================")


query_sliding = (

    sliding.writeStream

    .queryName("gold_sliding")

    .format("parquet")

    .outputMode("append")

    .option(

        "checkpointLocation",

        CHECKPOINT + "gold_sliding/"

    )

    .trigger(availableNow=True)

    .start(GOLD_SLIDING)

)


query_sliding.awaitTermination()


print("Sliding Window terminee.")

print("Destination :", GOLD_SLIDING)


# ==========================================================
# 10. SAUVEGARDE SESSION EN PARQUET
# ==========================================================

print("\n========================================")
print("ECRITURE SESSION WINDOW")
print("========================================")


query_sessions = (

    sessions.writeStream

    .queryName("gold_sessions")

    .format("parquet")

    .outputMode("append")

    .option(

        "checkpointLocation",

        CHECKPOINT + "gold_sessions/"

    )

    .trigger(availableNow=True)

    .start(GOLD_SESSION)

)


query_sessions.awaitTermination()


print("Session Window terminee.")

print("Destination :", GOLD_SESSION)


# ==========================================================
# 11. FIN DU TRAITEMENT
# ==========================================================

print("\n========================================")
print("PIPELINE GOLD TERMINE AVEC SUCCES")
print("========================================")

print("Tumbling Window : Delta Lake")

print("Sliding Window : Parquet")

print("Session Window : Parquet")

print("========================================")


spark.stop()