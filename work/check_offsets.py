import boto3
import json

from kafka import KafkaConsumer, TopicPartition

from botocore.config import Config


# ==========================================================
# 1. Connexion a MinIO
# ==========================================================

s3 = boto3.client(

    "s3",

    endpoint_url="http://minio:9000",

    aws_access_key_id="minioadmin",

    aws_secret_access_key="minioadmin123",

    region_name="us-east-1",

    config=Config(

        signature_version="s3v4",

        s3={"addressing_style": "path"}

    )

)


BUCKET = "lake"

PREFIX = "checkpoints/silver/"


# ==========================================================
# 2. Recherche du dernier micro-batch valide
# ==========================================================

paginator = s3.get_paginator("list_objects_v2")

batch_ids = []


for page in paginator.paginate(

    Bucket=BUCKET,

    Prefix=PREFIX + "commits/"

):

    for obj in page.get("Contents", []):

        filename = obj["Key"].split("/")[-1]

        if filename.isdigit():

            batch_ids.append(int(filename))


if not batch_ids:

    raise SystemExit(

        "Aucun micro-batch Silver valide."

    )


last_batch = max(batch_ids)


print("\n========================================")
print("CHECKPOINT SPARK SILVER")
print("========================================")

print("Dernier batch valide :", last_batch)


# ==========================================================
# 3. Lecture du fichier offsets
# ==========================================================

offset_key = PREFIX + "offsets/" + str(last_batch)


response = s3.get_object(

    Bucket=BUCKET,

    Key=offset_key

)


content = (

    response["Body"]

    .read()

    .decode("utf-8")

    .splitlines()

)


print("Fichier :", offset_key)


offset_data = json.loads(content[-1])

spark_offsets = offset_data["orders"]


print("\n===== OFFSETS SPARK =====")

print(

    json.dumps(

        spark_offsets,

        indent=4

    )

)


# ==========================================================
# 4. Connexion a Kafka
# ==========================================================

consumer = KafkaConsumer(

    bootstrap_servers="kafka:9092",

    group_id=None,

    enable_auto_commit=False

)


partitions = [

    TopicPartition(

        "orders",

        int(partition)

    )

    for partition in spark_offsets

]


kafka_offsets = consumer.end_offsets(partitions)


# ==========================================================
# 5. Comparaison Spark et Kafka
# ==========================================================

print("\n========================================")
print("COMPARAISON SPARK / KAFKA")
print("========================================")


total_spark = 0

total_kafka = 0

total_lag = 0


for tp in sorted(

    partitions,

    key=lambda x: x.partition

):

    spark_offset = spark_offsets[str(tp.partition)]

    kafka_offset = kafka_offsets[tp]

    lag = kafka_offset - spark_offset


    print("\nPartition :", tp.partition)

    print("Offset Spark :", spark_offset)

    print("Offset Kafka :", kafka_offset)

    print("Retard :", lag)


    total_spark += spark_offset

    total_kafka += kafka_offset

    total_lag += lag


# ==========================================================
# 6. Resultats globaux
# ==========================================================

print("\n========================================")
print("RESULTATS GLOBAUX")
print("========================================")

print("Total offsets Spark :", total_spark)

print("Total offsets Kafka :", total_kafka)

print("Retard total :", total_lag)


if total_lag == 0:

    print("Spark est a jour avec Kafka.")

elif total_lag > 0:

    print("Des messages restent a traiter.")

else:

    print("Attention : offsets Kafka incoherents.")


consumer.close()

print("========================================")