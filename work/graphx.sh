#!/bin/bash

set -eu

echo "========================================"
echo "FASTFOOD.MA - COMPILATION GRAPHX"
echo "========================================"

cd /home/work

# Creation d'un dossier temporaire

TEMP_DIR=$(mktemp -d)

trap 'rm -rf "$TEMP_DIR"' EXIT

# Compilation du programme Scala

echo "Compilation du fichier GraphJob.scala..."

java \
-Dscala.usejavacp=true \
-cp "/opt/spark/jars/*" \
scala.tools.nsc.Main \
-d "$TEMP_DIR" \
GraphJob.scala

echo "Compilation terminee avec succes."

# Creation du fichier JAR

echo "Creation du fichier graphjob.jar..."

jar cf /home/work/graphjob.jar \
-C "$TEMP_DIR" .

echo "Fichier JAR cree avec succes."

# Execution du programme Spark

echo "Demarrage de GraphX..."

echo "========================================"

/opt/spark/bin/spark-submit \
--class GraphJob \
--master spark://spark-master:7077 \
--properties-file /home/work/graphx.conf \
--driver-memory 1g \
--executor-memory 1g \
/home/work/graphjob.jar

echo "========================================"
echo "EXECUTION GRAPHX TERMINEE"
echo "========================================"