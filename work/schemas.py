from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    IntegerType
)

from pyspark.sql import functions as F


# ==========================================================
# 1. Schema des commandes Kafka
# ==========================================================

orders_schema = StructType([

    StructField("order_id", StringType(), True),

    StructField("restaurant_id", StringType(), True),

    StructField("customer_id", StringType(), True),

    StructField("city", StringType(), True),

    StructField("status", StringType(), True),

    StructField("amount_mad", DoubleType(), True),

    StructField("items_count", IntegerType(), True),

    StructField("distance_km", DoubleType(), True),

    StructField("courier_id", StringType(), True),

    StructField("event_time", StringType(), True)

])


# ==========================================================
# 2. Schema des restaurants
# ==========================================================

resto_schema = StructType([

    StructField("restaurant_id", StringType(), True),

    StructField("name", StringType(), True),

    StructField("city", StringType(), True),

    StructField("category", StringType(), True),

    StructField("latitude", DoubleType(), True),

    StructField("longitude", DoubleType(), True)

])


# ==========================================================
# 3. Classification des distances
# ==========================================================

def distance_band(col):

    return (

        F.when(col.isNull(), F.lit(None))

        .when(col < 2, "court")

        .when(col <= 5, "moyen")

        .otherwise("long")

    )