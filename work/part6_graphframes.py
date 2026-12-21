from spark_session import get_spark

from schemas import resto_schema

from graphframes import GraphFrame

from pyspark.sql import functions as F

from pyspark.sql.window import Window

import time


# ==========================================================
# PARTIE 6 : ANALYSE DE GRAPHES AVEC GRAPHFRAMES
# ==========================================================

spark = get_spark("FastFood-Part6-GraphFrames")

spark.sparkContext.setLogLevel("WARN")


print("\n========================================")
print("FASTFOOD.MA - GRAPHFRAMES")
print("========================================")

print("Version Spark :", spark.version)

print("Master :", spark.sparkContext.master)

print("========================================")


# ==========================================================
# 1. Configuration des chemins MinIO
# ==========================================================

SILVER_PATH = "s3a://lake/silver/orders_history/"

RESTAURANTS_PATH = "s3a://lake/bronze/ref/restaurants.json"

GRAPH_PATH = "s3a://lake/gold/graph_analysis/"


# ==========================================================
# 2. Lecture des commandes Silver
# ==========================================================

orders = (

    spark.read

    .parquet(SILVER_PATH)

    .cache()

)


print("\n===== SCHEMA COMMANDES =====")

orders.printSchema()


print(

    "Nombre total d'evenements Silver :",

    orders.count()

)


orders.select(

    "order_id",

    "customer_id",

    "restaurant_id",

    "courier_id",

    "city",

    "status",

    "event_time"

).show(10, False)


# ==========================================================
# 3. Lecture du referentiel restaurants
# ==========================================================

restaurants = (

    spark.read

    .schema(resto_schema)

    .json(RESTAURANTS_PATH)

    .cache()

)


print("\n===== REFERENTIEL RESTAURANTS =====")

restaurants.show(5, False)


print(

    "Nombre de restaurants :",

    restaurants.count()

)


# Verification de l'unicite des restaurants

invalid_restaurants = (

    restaurants

    .groupBy("restaurant_id")

    .count()

    .filter(

        "restaurant_id IS NULL OR count > 1"

    )

)


if invalid_restaurants.take(1):

    raise ValueError(

        "Identifiants restaurants invalides"

    )


# ==========================================================
# 4. Verification des cles manquantes
# ==========================================================

print("\n===== VERIFICATION DES CLES =====")


keys = [

    "order_id",

    "customer_id",

    "restaurant_id",

    "courier_id",

    "city",

    "status"

]


orders.select(

    *[

        F.sum(

            F.when(

                F.col(c).isNull()

                | (F.trim(F.col(c)) == ""),

                1

            ).otherwise(0)

        ).alias(c)

        for c in keys

    ]

).show()


# ==========================================================
# 5. Nettoyage des cles obligatoires
# ==========================================================

valid_orders = orders.dropna(

    subset=[

        "order_id",

        "customer_id",

        "restaurant_id",

        "city",

        "status",

        "event_time"

    ]

)


for c in [

    "order_id",

    "customer_id",

    "restaurant_id",

    "city",

    "status"

]:

    valid_orders = valid_orders.filter(

        F.trim(F.col(c)) != ""

    )


# Verification des restaurants existants

valid_orders = (

    valid_orders

    .join(

        restaurants.select(

            "restaurant_id",

            "city"

        ),

        ["restaurant_id", "city"],

        "left_semi"

    )

    .cache()

)


print(

    "Nombre de lignes rejetees :",

    orders.count() - valid_orders.count()

)


# ==========================================================
# 6. Verification des doublons
# ==========================================================

duplicates = (

    valid_orders

    .groupBy(

        "order_id",

        "status"

    )

    .count()

    .filter(

        F.col("count") > 1

    )

)


print(

    "Nombre de groupes de doublons :",

    duplicates.count()

)


# ==========================================================
# 7. Garder une seule ligne par commande
# ==========================================================

priority = (

    F.when(

        F.col("status").isin(

            "DELIVERED",

            "CANCELLED"

        ),

        3

    )

    .when(

        F.col("status") == "PICKED_UP",

        2

    )

    .otherwise(1)

)


window_order = (

    Window

    .partitionBy("order_id")

    .orderBy(

        priority.desc(),

        F.desc("event_time"),

        "status"

    )

)


orders_unique = (

    valid_orders

    .withColumn(

        "rn",

        F.row_number().over(window_order)

    )

    .filter(

        F.col("rn") == 1

    )

    .drop("rn")

    .cache()

)


nb_orders = orders_unique.count()


print("\n===== COMMANDES UNIQUES =====")

print("Nombre de commandes uniques :", nb_orders)


orders_unique.groupBy(

    "status"

).count().show()


# ==========================================================
# 8. Creation des sommets CLIENTS
# ==========================================================

customers = (

    orders_unique

    .select(

        F.concat(

            F.lit("customer:"),

            F.col("customer_id")

        ).alias("id"),

        F.lit("customer").alias("kind")

    )

    .distinct()

)


# ==========================================================
# 9. Creation des sommets COMMANDES
# ==========================================================

order_vertices = (

    orders_unique

    .select(

        F.concat(

            F.lit("order:"),

            F.col("order_id")

        ).alias("id"),

        F.lit("order").alias("kind")

    )

    .distinct()

)


# ==========================================================
# 10. Creation des sommets RESTAURANTS
# ==========================================================

restaurant_vertices = (

    restaurants

    .select(

        F.concat(

            F.lit("restaurant:"),

            F.col("restaurant_id")

        ).alias("id"),

        F.lit("restaurant").alias("kind")

    )

    .distinct()

)


# ==========================================================
# 11. Creation des sommets LIVREURS
# ==========================================================

couriers = (

    orders_unique

    .filter(

        F.col("courier_id").isNotNull()

        & (F.trim(F.col("courier_id")) != "")

    )

    .select(

        F.concat(

            F.lit("courier:"),

            F.col("courier_id")

        ).alias("id"),

        F.lit("courier").alias("kind")

    )

    .distinct()

)


# ==========================================================
# 12. Regroupement des sommets
# ==========================================================

vertices = (

    customers

    .unionByName(order_vertices)

    .unionByName(restaurant_vertices)

    .unionByName(couriers)

    .dropDuplicates(["id"])

    .cache()

)


print("\n========================================")
print("SOMMETS DU GRAPHE")
print("========================================")


vertices.show(10, False)


vertices.groupBy(

    "kind"

).count().show()


nb_vertices = vertices.count()


print("Nombre total de sommets :", nb_vertices)


# ==========================================================
# 13. Relation CLIENT -> COMMANDE
# ==========================================================

placed = orders_unique.select(

    F.concat(

        F.lit("customer:"),

        F.col("customer_id")

    ).alias("src"),

    F.concat(

        F.lit("order:"),

        F.col("order_id")

    ).alias("dst"),

    F.lit("PLACED").alias("relationship"),

    "city",

    "status",

    "event_time"

)


# ==========================================================
# 14. Relation COMMANDE -> RESTAURANT
# ==========================================================

from_restaurant = orders_unique.select(

    F.concat(

        F.lit("order:"),

        F.col("order_id")

    ).alias("src"),

    F.concat(

        F.lit("restaurant:"),

        F.col("restaurant_id")

    ).alias("dst"),

    F.lit("FROM_RESTAURANT").alias(

        "relationship"

    ),

    "city",

    "status",

    "event_time"

)


# ==========================================================
# 15. Relation COMMANDE -> LIVREUR
# ==========================================================

handled_by = (

    orders_unique

    .filter(

        F.col("courier_id").isNotNull()

        & (F.trim(F.col("courier_id")) != "")

    )

    .select(

        F.concat(

            F.lit("order:"),

            F.col("order_id")

        ).alias("src"),

        F.concat(

            F.lit("courier:"),

            F.col("courier_id")

        ).alias("dst"),

        F.lit("HANDLED_BY").alias(

            "relationship"

        ),

        "city",

        "status",

        "event_time"

    )

)


# ==========================================================
# 16. Regroupement des aretes
# ==========================================================

edges = (

    placed

    .unionByName(from_restaurant)

    .unionByName(handled_by)

    .dropna(

        subset=["src", "dst"]

    )

    .dropDuplicates([

        "src",

        "dst",

        "relationship"

    ])

    .cache()

)


print("\n========================================")
print("ARETES DU GRAPHE")
print("========================================")


edges.show(10, False)


edges.groupBy(

    "relationship"

).count().show()


nb_edges = edges.count()


print("Nombre total d'aretes :", nb_edges)


# ==========================================================
# 17. Creation du GraphFrame
# ==========================================================

print("\n===== CREATION GRAPHFRAME =====")


graph = GraphFrame(

    vertices,

    edges

)


print("GraphFrame cree avec succes.")

print("Nombre de sommets :", nb_vertices)

print("Nombre d'aretes :", nb_edges)


# ==========================================================
# 18. Calcul des degres et mesure du temps
# ==========================================================

print("\n===== CALCUL DES DEGRES =====")


start_time = time.perf_counter()


degrees = graph.degrees.cache()


nb_degrees = degrees.count()


duration = time.perf_counter() - start_time


print("Nombre de sommets de degre non nul :", nb_degrees)

print(

    "Temps GraphFrames :",

    round(duration, 4),

    "secondes"

)


print("\n===== DEGRE TOTAL =====")


degrees.orderBy(

    F.desc("degree"),

    "id"

).show(10, False)


print("\n===== DEGRE ENTRANT =====")


graph.inDegrees.orderBy(

    F.desc("inDegree"),

    "id"

).show(10, False)


print("\n===== DEGRE SORTANT =====")


graph.outDegrees.orderBy(

    F.desc("outDegree"),

    "id"

).show(10, False)


# ==========================================================
# 19. Regroupement des trois types de degres
# ==========================================================

all_degrees = (

    vertices

    .join(

        degrees,

        "id",

        "left"

    )

    .join(

        graph.inDegrees,

        "id",

        "left"

    )

    .join(

        graph.outDegrees,

        "id",

        "left"

    )

    .fillna(0)

    .cache()

)


print("\n===== TOUS LES DEGRES =====")


all_degrees.show(20, False)


# ==========================================================
# 20. Top 10 restaurants
# ==========================================================

top_restaurants = (

    all_degrees

    .filter(

        F.col("kind") == "restaurant"

    )

    .orderBy(

        F.desc("inDegree"),

        "id"

    )

)


print("\n===== TOP 10 RESTAURANTS =====")


top_restaurants.show(10, False)


# ==========================================================
# 21. Top 10 livreurs
# ==========================================================

top_couriers = (

    all_degrees

    .filter(

        F.col("kind") == "courier"

    )

    .orderBy(

        F.desc("inDegree"),

        "id"

    )

)


print("\n===== TOP 10 LIVREURS =====")


top_couriers.show(10, False)


# ==========================================================
# 22. Top 10 clients
# ==========================================================

top_customers = (

    all_degrees

    .filter(

        F.col("kind") == "customer"

    )

    .orderBy(

        F.desc("outDegree"),

        "id"

    )

)


print("\n===== TOP 10 CLIENTS =====")


top_customers.show(10, False)


# ==========================================================
# 23. Motif CLIENT -> COMMANDE -> RESTAURANT
# ==========================================================

motif_restaurant = (

    graph.find(

        "(c)-[p]->(o); (o)-[r]->(t)"

    )

    .filter(

        "p.relationship = 'PLACED' "

        "AND r.relationship = 'FROM_RESTAURANT'"

    )

    .selectExpr(

        "c.id AS customer",

        "o.id AS order_id",

        "t.id AS restaurant",

        "p.city AS city",

        "p.status AS status",

        "p.event_time AS event_time"

    )

)


print("\n===== MOTIF CLIENT COMMANDE RESTAURANT =====")


motif_restaurant.show(10, False)


# ==========================================================
# 24. Motif COMMANDE -> LIVREUR
# ==========================================================

motif_courier = (

    graph.find(

        "(o)-[h]->(l)"

    )

    .filter(

        "h.relationship = 'HANDLED_BY'"

    )

    .selectExpr(

        "o.id AS order_id",

        "l.id AS courier"

    )

)


print("\n===== MOTIF COMMANDE LIVREUR =====")


motif_courier.show(10, False)


# ==========================================================
# 25. Motifs complets
# ==========================================================

motifs = (

    motif_restaurant

    .join(

        motif_courier,

        "order_id",

        "left"

    )

    .cache()

)


print("\n===== MOTIFS COMPLETS =====")


motifs.show(10, False)


nb_motifs = motifs.count()


print("Nombre de motifs :", nb_motifs)


if nb_motifs != nb_orders:

    raise ValueError(

        "Le nombre de motifs ne correspond pas "

        "au nombre de commandes."

    )


# ==========================================================
# 26. Analyse par ville
# ==========================================================

stats_city = (

    motifs

    .groupBy("city")

    .agg(

        F.count("*").alias(

            "nb_commandes"

        ),

        F.countDistinct("customer").alias(

            "nb_clients"

        ),

        F.countDistinct("restaurant").alias(

            "nb_restaurants"

        ),

        F.countDistinct("courier").alias(

            "nb_livreurs"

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

        ).alias("nb_annulations")

    )

    .orderBy("city")

    .cache()

)


print("\n===== STATISTIQUES PAR VILLE =====")


stats_city.show(20, False)


# ==========================================================
# 27. Concentration des livraisons
# ==========================================================

concentrations = (

    motifs

    .filter(

        F.col("status") == "DELIVERED"

    )

    .filter(

        F.col("courier").isNotNull()

    )

    .groupBy(

        "city",

        "restaurant",

        "courier"

    )

    .agg(

        F.count("*").alias(

            "nb_associations"

        )

    )

    .join(

        stats_city.select(

            "city",

            "nb_livraisons"

        ),

        "city"

    )

    .withColumn(

        "pourcentage",

        F.round(

            F.col("nb_associations") * 100.0

            / F.col("nb_livraisons"),

            2

        )

    )

)


rank_window = (

    Window

    .partitionBy("city")

    .orderBy(

        F.desc("nb_associations"),

        "restaurant",

        "courier"

    )

)


top_concentrations = (

    concentrations

    .withColumn(

        "rang",

        F.row_number().over(rank_window)

    )

    .filter(

        F.col("rang") <= 5

    )

)


print("\n===== CONCENTRATIONS PAR VILLE =====")


top_concentrations.orderBy(

    "city",

    "rang"

).show(20, False)


# ==========================================================
# 28. Sauvegarde des resultats dans MinIO
# ==========================================================

print("\n========================================")
print("EXPORT DES RESULTATS GRAPHFRAMES")
print("========================================")


def save_parquet(df, name):

    path = GRAPH_PATH + name

    df.write.mode("overwrite").parquet(path)

    print("Export termine :", path)


save_parquet(vertices, "vertices")

save_parquet(edges, "edges")

save_parquet(all_degrees, "degrees")

save_parquet(top_restaurants, "top_restaurants")

save_parquet(top_couriers, "top_couriers")

save_parquet(top_customers, "top_customers")

save_parquet(motifs, "motifs")

save_parquet(stats_city, "cities")

save_parquet(top_concentrations, "concentrations")


# ==========================================================
# 29. Resume final
# ==========================================================

print("\n========================================")
print("RESULTATS FINAUX GRAPHFRAMES")
print("========================================")

print("Nombre de commandes :", nb_orders)

print("Nombre de sommets :", nb_vertices)

print("Nombre d'aretes :", nb_edges)

print("Nombre de motifs :", nb_motifs)

print(

    "Temps de calcul des degres :",

    round(duration, 4),

    "secondes"

)

print("Destination :", GRAPH_PATH)

print("GRAPHFRAMES TERMINE AVEC SUCCES")

print("========================================")


spark.stop()