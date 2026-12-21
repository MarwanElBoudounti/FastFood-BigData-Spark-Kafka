from spark_session import get_spark

from pyspark.sql import functions as F


# ==========================================================
# 1. Creation de la SparkSession
# ==========================================================

spark = get_spark("FastFood-Verification-Gold")

spark.sparkContext.setLogLevel("WARN")


GOLD_TUMBLING = "s3a://lake/gold/kpi_city_10min/"

GOLD_SLIDING = "s3a://lake/gold/annulations/"

GOLD_SESSION = "s3a://lake/gold/sessions/"


print("\n========================================")
print("VERIFICATION DE LA COUCHE GOLD")
print("========================================")


# ==========================================================
# 2. Lecture Delta Lake
# ==========================================================

gold = (

    spark.read

    .format("delta")

    .load(GOLD_TUMBLING)

)


print("\n===== SCHEMA DELTA LAKE =====")

gold.printSchema()


print(

    "Nombre de lignes Gold :",

    gold.count()

)


# ==========================================================
# 3. Tumbling Window
# ==========================================================

print("\n===== TUMBLING WINDOW - 10 MINUTES =====")


gold.selectExpr(

    "city",

    "window.start AS debut",

    "window.end AS fin",

    "nb_commandes",

    "nb_livraisons",

    "nb_annulations",

    "ca_mad"

).orderBy(

    "debut",

    "city"

).show(50, False)


# ==========================================================
# 4. Chiffre d'affaires par ville
# ==========================================================

print("\n===== CHIFFRE D'AFFAIRES PAR VILLE =====")


stats_city = (

    gold.groupBy("city")

    .agg(

        F.sum("nb_commandes").alias(

            "total_commandes"

        ),

        F.sum("nb_livraisons").alias(

            "total_livraisons"

        ),

        F.sum("nb_annulations").alias(

            "total_annulations"

        ),

        F.round(

            F.sum("ca_mad"),

            2

        ).alias("ca_total_mad")

    )

    .orderBy(

        F.desc("ca_total_mad")

    )

)


stats_city.show(20, False)


# ==========================================================
# 5. Statistiques globales
# ==========================================================

print("\n===== STATISTIQUES GLOBALES =====")


gold.agg(

    F.sum("nb_commandes").alias(

        "total_commandes"

    ),

    F.sum("nb_livraisons").alias(

        "total_livraisons"

    ),

    F.sum("nb_annulations").alias(

        "total_annulations"

    ),

    F.round(

        F.sum("ca_mad"),

        2

    ).alias("ca_total_mad"),

    F.round(

        F.sum("nb_annulations") * 100.0

        / F.sum("nb_commandes"),

        2

    ).alias("taux_annulation_global")

).show(False if False else 20, truncate=False)


# ==========================================================
# 6. DESCRIBE HISTORY
# ==========================================================

print("\n========================================")
print("HISTORIQUE DELTA LAKE")
print("========================================")


history = spark.sql(

    f"DESCRIBE HISTORY delta.`{GOLD_TUMBLING}`"

)


history.select(

    "version",

    "timestamp",

    "operation",

    "readVersion",

    "isolationLevel",

    "isBlindAppend"

).orderBy(

    F.desc("version")

).show(20, False)


print("\n===== METRIQUES DELTA LAKE =====")


history.select(

    "version",

    "operation",

    "operationMetrics"

).show(20, False)


# ==========================================================
# 7. Sliding Window
# ==========================================================

print("\n===== SLIDING WINDOW =====")


sliding = spark.read.parquet(

    GOLD_SLIDING

)


sliding.printSchema()


sliding.selectExpr(

    "city",

    "window.start AS debut",

    "window.end AS fin",

    "nb_commandes",

    "nb_annulations",

    "taux_annulation"

).orderBy(

    "debut",

    "city"

).show(50, False)


# ==========================================================
# 8. Classement des taux d'annulation
# ==========================================================

print("\n===== TOP TAUX D'ANNULATION =====")


sliding.selectExpr(

    "city",

    "window.start AS debut",

    "window.end AS fin",

    "nb_commandes",

    "nb_annulations",

    "taux_annulation"

).orderBy(

    F.desc("taux_annulation")

).show(10, False)


# ==========================================================
# 9. Lecture des sessions
# ==========================================================

print("\n========================================")
print("SESSION WINDOW")
print("========================================")


sessions = spark.read.parquet(

    GOLD_SESSION

)


print("\n===== SCHEMA DES SESSIONS =====")

sessions.printSchema()


print(

    "Nombre total de sessions :",

    sessions.count()

)


# ==========================================================
# 10. Calcul des durees
# ==========================================================

sessions = (

    sessions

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


# ==========================================================
# 11. Affichage des sessions
# ==========================================================

print("\n===== SESSIONS DES LIVREURS =====")


sessions.selectExpr(

    "city",

    "courier_id",

    "session.start AS debut_session",

    "session.end AS fin_session",

    "nb_activites",

    "nb_livraisons",

    "duree_activite_minutes",

    "duree_session_minutes"

).orderBy(

    F.desc("duree_activite_minutes")

).show(30, False)


# ==========================================================
# 12. Statistiques des sessions par ville
# ==========================================================

print("\n===== STATISTIQUES DES SESSIONS PAR VILLE =====")


sessions.groupBy("city").agg(

    F.count("*").alias(

        "nb_sessions"

    ),

    F.countDistinct("courier_id").alias(

        "nb_livreurs"

    ),

    F.round(

        F.avg("duree_activite_minutes"),

        2

    ).alias("duree_moyenne_minutes"),

    F.max("duree_activite_minutes").alias(

        "duree_max_minutes"

    ),

    F.sum("nb_livraisons").alias(

        "total_livraisons"

    )

).orderBy("city").show(20, False)


# ==========================================================
# 13. Top 10 des livreurs
# ==========================================================

print("\n===== TOP 10 LIVREURS =====")


sessions.groupBy(

    "city",

    "courier_id"

).agg(

    F.count("*").alias(

        "nb_sessions"

    ),

    F.sum("nb_livraisons").alias(

        "total_livraisons"

    ),

    F.round(

        F.sum("duree_activite_minutes"),

        2

    ).alias("duree_totale_minutes")

).orderBy(

    F.desc("total_livraisons")

).show(10, False)


# ==========================================================
# 14. Fin de la verification
# ==========================================================

print("\n========================================")
print("VERIFICATION GOLD TERMINEE AVEC SUCCES")
print("========================================")


spark.stop()