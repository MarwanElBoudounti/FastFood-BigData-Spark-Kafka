"""PARTIE 2 : traitement batch avec SparkCore (RDD)."""
import json, operator, time
from spark_session import get_spark

spark = get_spark("FastFood-Part2-RDD")
sc = spark.sparkContext
PATH = "s3a://lake/bronze/history/orders_history.jsonl"


def parse(line):
    try:
        return json.loads(line)
    except Exception:
        return None


# 1. Chargement + parsing (transformations lazy)
t0 = time.time()
raw = sc.textFile(PATH)
orders = raw.map(parse).filter(lambda o: o is not None)

# 2. Uniquement DELIVERED
delivered = orders.filter(lambda o: o.get("status") == "DELIVERED").cache()

# 3. CA total par ville (map + reduceByKey -> shuffle)
ca_rdd = delivered.map(lambda o: (o["city"], float(o["amount_mad"]))).reduceByKey(operator.add)
ca = sorted(ca_rdd.collect())  # ACTION
t_ca = time.time() - t0

# 4. Panier moyen par ville : somme et compte en UN seul passage (aggregateByKey)
avg_rdd = (delivered.map(lambda o: (o["city"], float(o["amount_mad"])))
           .aggregateByKey((0.0, 0),
                           lambda acc, v: (acc[0] + v, acc[1] + 1),      # seqOp (dans la partition)
                           lambda a, b: (a[0] + b[0], a[1] + b[1]))      # combOp (entre partitions)
           .mapValues(lambda s: (s[0] / s[1], s[1])))
avg = sorted(avg_rdd.collect())  # ACTION
# Variante equivalente : map(lambda o:(city,(amt,1))).reduceByKey(lambda a,b:(a[0]+b[0],a[1]+b[1]))

# 5. Top 5 restaurants par nb de commandes livrees
top5 = (delivered.map(lambda o: (o["restaurant_id"], 1))
        .reduceByKey(operator.add)
        .takeOrdered(5, key=lambda kv: -kv[1]))  # ACTION

# ---- Affichage
print("\n=== CA total par ville (commandes DELIVERED) ===")
for city, v in ca:
    print(f"{city:<12} {v:>14,.2f} MAD")
print("\n=== Panier moyen par ville ===")
for city, (m, n) in avg:
    print(f"{city:<12} panier moyen = {m:>8.2f} MAD   ({n} commandes)")
print("\n=== Top 5 restaurants (commandes livrees) ===")
for rid, n in top5:
    print(f"{rid}  {n}")
print(f"\nTemps CA/ville (lecture + parsing + filtre + reduceByKey) : {t_ca:.2f} s")
print("Nb partitions du RDD de depart :", raw.getNumPartitions())

# 6. Lineage
print("\n=== LINEAGE (toDebugString) ===")
print(ca_rdd.toDebugString().decode())
print("""
Transformations (lazy) : textFile, map, filter, reduceByKey, aggregateByKey, mapValues, cache
Actions (declenchent le job) : collect, takeOrdered, count, take
""")

with open("/home/work/results_part2.json", "w") as f:
    json.dump({"t_ca_rdd_s": t_ca, "ca": ca, "avg": avg, "top5": top5}, f, indent=2)

input("Spark UI : http://localhost:4040 -> onglet Jobs > DAG Visualization, Stages. Capture puis Entree...")
spark.stop()
