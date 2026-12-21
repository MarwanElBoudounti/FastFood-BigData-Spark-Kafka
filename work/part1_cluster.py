"""PARTIE 1 : SparkSession sur le cluster + test MinIO."""
from spark_session import get_spark

spark = get_spark("FastFood-Part1-Cluster")
sc = spark.sparkContext

print("=" * 60)
print("Version Spark      :", spark.version)
print("Master             :", sc.master)
print("appName            :", sc.appName)
print("defaultParallelism :", sc.defaultParallelism)
print("applicationId      :", sc.applicationId)
print("=" * 60)

# Test de calcul distribue
print("Somme 1..1_000_000 :", sc.parallelize(range(1, 1_000_001), 8).sum())

# Test d'ecriture / lecture dans MinIO (bucket lake)
spark.range(10).write.mode("overwrite").parquet("s3a://lake/tmp_test/")
print("Lecture MinIO OK, lignes :", spark.read.parquet("s3a://lake/tmp_test/").count())

input("\nGarde la session ouverte : fais la capture de http://localhost:8080 (2 Workers + 1 application). Entree pour quitter...")
spark.stop()
