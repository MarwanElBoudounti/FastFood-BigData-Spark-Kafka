# Notes pour le rapport (Jalon 1) – a reformuler avec vos mots et vos mesures

## Partie 1 (1 page max)
**Roles dans notre deploiement**
- **Driver** : processus Python lance dans le conteneur `jupyter` ; il construit le DAG, planifie les stages/tasks et collecte les resultats (`collect`, `takeOrdered`).
- **SparkContext / SparkSession** : point d'entree cote driver ; il se connecte au master `spark://spark-master:7077`, demande des ressources et expose l'API RDD (`sc`) et DataFrame (`spark`).
- **Cluster Manager** : le Master standalone (conteneur `spark-master`) ; il alloue les coeurs/memoire des 2 Workers a l'application.
- **Workers / Executors** : chaque Worker (2 coeurs, 2 Go) lance un Executor (JVM) qui execute les tasks sur ses partitions, garde le cache en memoire et lit directement MinIO via S3A. `defaultParallelism` = 4 (2 workers x 2 coeurs).

**Deux limites de MapReduce corrigees par Spark**
1. *I/O disque entre chaque etape* : MapReduce ecrit sur HDFS entre chaque job. Spark garde les donnees en memoire (`cache()`, DAG de stages) : dans notre projet, l'historique DELIVERED est lu une fois puis reutilise pour CA, panier moyen et top 5.
2. *Pas de temps reel / modele batch rigide, API verbeuse* : MapReduce ne sait pas traiter le flux Kafka en micro-batch ; Spark propose Structured Streaming (Parties 4-5) et une API unifiee (RDD, SQL, streaming, graphes) avec optimiseur Catalyst.

## Partie 2
- Transformations (lazy) : `textFile, map, filter, reduceByKey, aggregateByKey, mapValues, cache`. Actions : `collect, takeOrdered`.
- **Shuffle** : `reduceByKey` doit regrouper toutes les valeurs d'une meme cle (ville) sur une meme partition -> redistribution reseau entre executors, ecriture de fichiers shuffle. Spark fait d'abord une combinaison locale (map-side combine) pour reduire les donnees echangees. Le shuffle coupe le job en **2 stages** (ShuffleMapStage, puis ResultStage) ; indiquez le nombre reel vu dans Spark UI (un job par action).
- **Lineage / tolerance aux pannes** : chaque RDD memorise comment il derive de son parent (`toDebugString`). Si un executor tombe, Spark recalcule seulement les partitions perdues a partir du fichier source en rejouant les transformations, sans replication des donnees intermediaires.
- Captures : Spark UI > Jobs > DAG Visualization + Stages.

## Partie 3
- **UDF vs when/otherwise** : l'UDF Python est une boite noire pour Catalyst : serialisation JVM <-> Python ligne par ligne (`BatchEvalPython` dans le plan), pas de whole-stage codegen, pas d'optimisation. `when/otherwise` reste une expression native Catalyst, compilee par Tungsten (codegen, memoire off-heap) -> plus rapide. Appuyez-vous sur `timings.json`.
- **explain(True)** (`explain_join.txt`) : Parsed Logical Plan -> Analyzed -> **Optimized Logical Plan** (Catalyst : predicate pushdown du filtre DELIVERED, column pruning) -> **Physical Plan** : `BroadcastHashJoin` (restaurants ~200 lignes < 10 Mo, broadcast auto) ; avec le seuil a -1 on obtient `SortMergeJoin` (shuffle + tri des deux cotes).
- **RDD vs DataFrame vs Dataset** :
  | | RDD | DataFrame | Dataset |
  |---|---|---|---|
  | Typage | objets Python/Java, pas de schema | schema (Row), erreurs a l'execution | type a la compilation (Scala/Java uniquement) |
  | Optimisation | aucune (fonctions opaques) | Catalyst + Tungsten | Catalyst + Tungsten (encodeurs) |
  | Usage | controle bas niveau | analyse structuree, SQL | typage fort en Scala |
  En PySpark il n'y a pas de Dataset type : DataFrame = Dataset[Row]. Citez vos temps mesures (RDD Partie 2 vs DataFrame/SQL Partie 3).

## Captures a fournir (Jalon 1)
1. Spark Master UI : 2 Workers ALIVE
2. Console MinIO : bucket `lake` (+ `silver/orders_history/city=.../` visibles)
3. Sortie `part1_cluster.py`
4. Tableaux CA / panier moyen / top 5 (Partie 2) + DAG & stages
5. `toDebugString()`
6. `explain(True)` commente
7. `mc ls --recursive local/lake/`
