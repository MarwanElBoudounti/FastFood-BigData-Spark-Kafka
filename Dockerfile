FROM apache/spark:3.5.3-python3 AS sparkdist

FROM python:3.11-slim-bookworm

USER root

COPY --from=sparkdist /opt/spark /opt/spark

RUN apt-get update && apt-get install -y \
    curl \
    bash \
    procps \
    openjdk-17-jdk-headless \
    && rm -rf /var/lib/apt/lists/*

RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/jdk

ENV JAVA_HOME=/opt/jdk
ENV SPARK_HOME=/opt/spark
ENV PATH="/opt/spark/bin:${PATH}"

# Dépendances MinIO

RUN curl -fsSL -o /opt/spark/jars/hadoop-aws-3.3.4.jar \
    https://repo.maven.apache.org/maven2/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar

RUN curl -fsSL -o /opt/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
    https://repo.maven.apache.org/maven2/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar

# Dépendances Kafka

RUN curl -fsSL -o /opt/spark/jars/spark-sql-kafka.jar \
    https://repo.maven.apache.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.12/3.5.3/spark-sql-kafka-0-10_2.12-3.5.3.jar

RUN curl -fsSL -o /opt/spark/jars/spark-token-provider-kafka.jar \
    https://repo.maven.apache.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.12/3.5.3/spark-token-provider-kafka-0-10_2.12-3.5.3.jar

RUN curl -fsSL -o /opt/spark/jars/kafka-clients.jar \
    https://repo.maven.apache.org/maven2/org/apache/kafka/kafka-clients/3.4.1/kafka-clients-3.4.1.jar

RUN curl -fsSL -o /opt/spark/jars/commons-pool2.jar \
    https://repo.maven.apache.org/maven2/org/apache/commons/commons-pool2/2.11.1/commons-pool2-2.11.1.jar

# Dépendances Delta Lake

RUN curl -fsSL -o /opt/spark/jars/delta-spark.jar \
    https://repo.maven.apache.org/maven2/io/delta/delta-spark_2.12/3.2.0/delta-spark_2.12-3.2.0.jar

RUN curl -fsSL -o /opt/spark/jars/delta-storage.jar \
    https://repo.maven.apache.org/maven2/io/delta/delta-storage/3.2.0/delta-storage-3.2.0.jar

# Dépendances GraphFrames

RUN curl -fsSL -o /opt/spark/jars/graphframes.jar \
    https://repo.maven.apache.org/maven2/io/graphframes/graphframes-spark3_2.12/0.9.3/graphframes-spark3_2.12-0.9.3.jar

# Bibliothèques Python

RUN pip install --no-cache-dir \
    jupyterlab \
    pandas \
    matplotlib \
    boto3 \
    kafka-python==2.2.15 \
    graphframes-py==0.9.3

ENV PYTHONPATH=/opt/spark/python:/opt/spark/python/lib/py4j-0.10.9.7-src.zip

ENV PYSPARK_PYTHON=python3
ENV PYSPARK_DRIVER_PYTHON=python3

WORKDIR /home/work

COPY mc.py /usr/local/bin/mc

RUN sed -i 's/\r$//' /usr/local/bin/mc \
    && chmod +x /usr/local/bin/mc