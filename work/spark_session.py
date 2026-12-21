from pyspark.sql import SparkSession

MASTER = "spark://spark-master:7077"


def get_spark(app_name="FastFood"):

    spark = (
        SparkSession.builder
        .appName(app_name)
        .master(MASTER)

        # Configuration du Driver
        .config("spark.driver.host", "jupyter")
        .config("spark.driver.bindAddress", "0.0.0.0")
        .config("spark.driver.port", "7001")
        .config("spark.blockManager.port", "7002")

        # Ressources
        .config("spark.executor.memory", "1g")
        .config("spark.sql.shuffle.partitions", "8")

        # Configuration MinIO
        .config(
            "spark.hadoop.fs.s3a.endpoint",
            "http://minio:9000"
        )
        .config(
            "spark.hadoop.fs.s3a.access.key",
            "minioadmin"
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            "minioadmin123"
        )
        .config(
            "spark.hadoop.fs.s3a.path.style.access",
            "true"
        )
        .config(
            "spark.hadoop.fs.s3a.connection.ssl.enabled",
            "false"
        )
        .config(
            "spark.hadoop.fs.s3a.impl",
            "org.apache.hadoop.fs.s3a.S3AFileSystem"
        )

        # Configuration Delta Lake
        .config(
            "spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension"
        )
        .config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog"
        )

        # Configuration du temps
        .config("spark.sql.session.timeZone", "UTC")

        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark