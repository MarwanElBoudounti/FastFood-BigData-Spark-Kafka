"""PARTIE 3 : Spark SQL et DataFrames."""
import json, time
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DoubleType, IntegerType)
from spark_session import get_spark

spark = get_spark("FastFood-Part3-DataFrames")
ORDERS = "s3a://lake/bronze/history/orders_history.jsonl"
RESTOS = "s3a://lake/bronze/ref/restaurants.json"

# ---------- 1. Schemas explicites (pas d'inference)
orders_schema = StructType([
    StructField("order_id", StringType()),
    StructField("restaurant_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("city", StringType()),
    StructField("status", StringType()),
    StructField("amount_mad", DoubleType()),
    StructField("items_count", IntegerType()),
    StructField("distance_km", DoubleType()),
    StructField("courier_id", StringType()),
    StructField("event_time", StringType()),
])
resto_schema = StructType([
    StructField("restaurant_id", StringType()),
    StructField("name", StringType()),
    StructField("city", StringType()),
    StructField("category", StringType()),
    StructField("latitude", DoubleType()),
    StructField("longitude", DoubleType()),
])

orders = spark.read.schema(orders_schema).json(ORDERS)
# Si votre restaurants.json est un tableau JSON [ {...}, {...} ] ajoutez .option("multiLine", True)
resto = spark.read.schema(resto_schema).json(RESTOS)
resto_r = resto.withColumnRenamed("city", "restaurant_city")  # evite la colonne "city" dupliquee
orders.printSchema()

timings = {}

# ---------- 2. CA par ville : DataFrame API (temps comparable a la Partie 2)
t0 = time.time()
ca_df = (orders.filter(F.col("status") == "DELIVERED")
         .groupBy("city")
         .agg(F.round(F.sum("amount_mad"), 2).alias("ca_total"),
              F.round(F.avg("amount_mad"), 2).alias("panier_moyen"),
              F.count("*").alias("nb_commandes"))
         .orderBy("city"))
ca_df.show()
timings["t_ca_dataframe_s"] = time.time() - t0

# ... puis en SQL
orders.createOrReplaceTempView("orders")
resto_r.createOrReplaceTempView("restaurants")
t0 = time.time()
spark.sql("""
    SELECT city, ROUND(SUM(amount_mad),2) AS ca_total
    FROM orders WHERE status = 'DELIVERED'
    GROUP BY city ORDER BY city
""").show()
timings["t_ca_sql_s"] = time.time() - t0

# ---------- 3. Jointure + CA par categorie et ville
joined = orders.filter(F.col("status") == "DELIVERED").join(resto_r, "restaurant_id", "inner")
joined.groupBy("city", "category").agg(F.round(F.sum("amount_mad"), 2).alias("ca_total")) \
      .orderBy("city", F.desc("ca_total")).show(40, truncate=False)

# ---------- 4. UDF vs when/otherwise
@F.udf(StringType())
def distance_band_udf(d):
    if d is None:
        return None
    if d < 2:
        return "court"
    if d <= 5:
        return "moyen"
    return "long"


def distance_band_native(col):
    return (F.when(col.isNull(), F.lit(None))
            .when(col < 2, "court")
            .when(col <= 5, "moyen")
            .otherwise("long"))


def bench(df, label):
    t0 = time.time()
    df.write.format("noop").mode("overwrite").save()  # force l'execution complete sans ecrire
    t = time.time() - t0
    timings[label] = t
    return t


df_udf = orders.withColumn("distance_band", distance_band_udf("distance_km"))
df_nat = orders.withColumn("distance_band", distance_band_native(F.col("distance_km")))
bench(df_nat, "warmup")  # echauffement JVM / cache de fichiers
t_udf = bench(df_udf, "t_udf_s")
t_nat = bench(df_nat, "t_when_otherwise_s")
print(f"UDF Python : {t_udf:.2f}s | when/otherwise : {t_nat:.2f}s")
print("--- plan UDF (cherchez BatchEvalPython) ---")
df_udf.explain()
print("--- plan natif ---")
df_nat.explain()

# ---------- 5. Silver : nettoyage + enrichissement + Parquet partitionne par city
clean = (orders
         .dropna(subset=["order_id", "restaurant_id", "customer_id", "city", "status", "event_time"])
         .filter((F.col("amount_mad") > 0) & (F.col("distance_km") >= 0))
         .dropDuplicates(["order_id", "status"])
         .withColumn("event_ts", F.to_timestamp("event_time"))
         .withColumn("event_date", F.to_date("event_ts"))
         .withColumn("distance_band", distance_band_native(F.col("distance_km"))))
silver = clean.join(resto_r.select("restaurant_id", F.col("name").alias("restaurant_name"),
                                   "category", "restaurant_city"), "restaurant_id", "left")
silver.write.mode("overwrite").partitionBy("city").parquet("s3a://lake/silver/orders_history/")
print("Lignes brutes :", orders.count(), "| Lignes silver :", spark.read.parquet("s3a://lake/silver/orders_history/").count())

# ---------- 6. explain(True) sur la jointure
q = (orders.filter(F.col("status") == "DELIVERED")
     .join(resto_r, "restaurant_id")
     .groupBy("city", "category").agg(F.sum("amount_mad").alias("ca")))
print("\n########## explain(True) - jointure (broadcast auto) ##########")
q.explain(True)
with open("/home/work/explain_join.txt", "w") as f:
    f.write(q._jdf.queryExecution().toString())

# Demonstration SortMergeJoin : on desactive le broadcast automatique
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
q2 = orders.join(resto_r, "restaurant_id")
print("\n########## explain(True) - jointure SANS broadcast (SortMergeJoin) ##########")
q2.explain(True)
spark.conf.set("spark.sql.autoBroadcastJoinThreshold", str(10 * 1024 * 1024))

# ---------- 7. Comparaison des temps RDD / DataFrame
try:
    p2 = json.load(open("/home/work/results_part2.json"))
    timings["t_ca_rdd_s"] = p2["t_ca_rdd_s"]
except Exception:
    pass
print("\n=== TEMPS MESURES ===")
for k, v in timings.items():
    print(f"{k:<24}{v:>8.2f} s")
json.dump(timings, open("/home/work/timings.json", "w"), indent=2)

input("\nSpark UI http://localhost:4040 : captures DAG/Stages + onglet SQL. Entree pour quitter...")
spark.stop()
