# FastFood.ma — Pipeline Big Data avec Apache Spark et Kafka

## Projet Écosystème Big Data 2

**Établissement :** EMSI  
**Niveau :** 5ème année  
**Année universitaire :** 2026–2027


---

## 1. Présentation du projet

Ce projet consiste à concevoir et déployer un pipeline Big Data
permettant de traiter et d'analyser les commandes d'une plateforme
fictive de livraison de repas nommée FastFood.ma.

La plateforme couvre quatre villes marocaines.

- Casablanca
- Rabat
- Marrakech
- Tanger

Les commandes sont générées sous forme d'événements JSON,
transmises à Apache Kafka, puis traitées par Apache Spark.

Les résultats sont stockés dans un Data Lake MinIO organisé
en trois couches Bronze, Silver et Gold.

Le projet comprend également une analyse des relations entre
les clients, commandes, restaurants et livreurs avec GraphFrames
et GraphX.

---

## 2. Objectifs

- Déployer un cluster Spark avec Docker Compose.
- Manipuler les RDD avec SparkCore.
- Réaliser des analyses avec Spark SQL et les DataFrames.
- Consommer des événements Kafka en temps réel.
- Gérer les doublons et les événements tardifs.
- Enrichir les données avec un référentiel statique.
- Calculer des indicateurs avec des fenêtres temporelles.
- Stocker les résultats au format Parquet et Delta Lake.
- Tester la reprise après interruption.
- Construire et analyser un graphe de commandes.
- Comparer GraphFrames et GraphX.

---

## 3. Technologies utilisées

| Technologie | Version | Utilisation |
|---|---|---|
| Apache Spark | 3.5.3 | Traitement distribué |
| Apache Kafka | 3.8.0 | Streaming |
| Python | 3.11 | Développement PySpark |
| Scala | 2.12 | Développement GraphX |
| Java | 17 | Exécution JVM |
| GraphFrames | 0.9.3 | Analyse de graphes |
| GraphX | Spark 3.5.3 | Analyse de graphes avec Scala |
| Delta Lake | 3.2.0 | Stockage transactionnel |
| Hadoop AWS | 3.3.4 | Connexion S3A |
| MinIO | S3 compatible | Data Lake |
| Docker Compose | V2 | Orchestration |
| Matplotlib | Python | Visualisation |
| JupyterLab | Python | Environnement de travail |

---

## 4. Architecture

Le déploiement comprend :

- Un broker Kafka en mode KRaft.
- Un topic orders contenant trois partitions.
- Un Spark Master.
- Deux Spark Workers.
- Un serveur MinIO.
- Un conteneur Jupyter.
- Un client MinIO compatible mc.

```mermaid
flowchart TD
    A[Producer Python] --> B[Apache Kafka]
    B --> C[Spark Structured Streaming]
    C --> D[Bronze - JSON]
    C --> E[Silver - Parquet]
    F[Restaurants JSON] --> E
    E --> G[Gold - Delta Lake et Parquet]
    H[Historique Silver] --> I[GraphFrames]
    I --> J[GraphX]
    I --> K[Visualisations

✅ **Tes six visualisations sont réussies ! Tu as terminé le développement des six parties de ton projet FastFood.ma.**

J'ai vérifié toutes les images que tu viens de m'envoyer. Elles sont lisibles, cohérentes avec les résultats de tes traitements Spark et exploitables dans ton rapport et ta soutenance.

# 1. Validation des visualisations

| Visualisation | Résultat | État |
|---|---|---|
| Graphe des relations par ville | Les quatre types de sommets et les trois relations | ✅ |
| Commandes et livraisons par ville | Comparaison des quatre villes | ✅ |
| Top 10 restaurants | R-031 avec 115 commandes | ✅ |
| Top 10 livreurs | L-TAN-05 avec 170 affectations | ✅ |
| PageRank | L-TAN-05 avec un score de 49,874 | ✅ |
| Comparaison des performances | Accélération de 3,79 fois | ✅ |

# 2. Interprétation des résultats pour ton rapport

Tu peux utiliser les paragraphes suivants sous tes figures.

## Figure 1 — Modélisation du graphe FastFood.ma

> Le graphe représente les interactions entre les clients, les commandes, les restaurants et les livreurs. Chaque client est relié à une commande par la relation PLACED. La commande est ensuite associée à un restaurant par FROM_RESTAURANT et à un livreur par HANDLED_BY. La visualisation présente un exemple réel extrait du jeu de données simulé pour chacune des quatre villes étudiées.

## Figure 2 — Répartition des commandes et livraisons

| Ville | Commandes | Livraisons | Taux de livraison |
|---|---:|---:|---:|
| Casablanca | 4 257 | 3 722 | 87,43 % |
| Marrakech | 4 238 | 3 726 | 87,92 % |
| Rabat | 4 215 | 3 729 | 88,47 % |
| Tanger | 4 288 | 3 817 | 89,02 % |
| **Total** | **16 998** | **14 994** | **88,21 %** |

> La répartition des commandes est relativement équilibrée entre les quatre villes. Tanger enregistre le volume le plus élevé avec 4 288 commandes et 3 817 livraisons, soit un taux de livraison de 89,02 %. Casablanca présente le taux de livraison le plus faible avec 87,43 %. Ces différences restent limitées et doivent être interprétées en tenant compte du caractère simulé des données.

## Figure 3 — Restaurants les plus sollicités

> Le restaurant R-031 occupe la première position avec 115 commandes, suivi de R-197 avec 107 commandes et de R-037 avec 106 commandes. Le calcul des degrés entrants permet d'identifier les restaurants les plus sollicités de la plateforme et d'étudier la répartition de la demande.

## Figure 4 — Livreurs les plus sollicités

> Le livreur L-TAN-05 possède le degré entrant le plus élevé avec 170 affectations. Il est suivi de L-CAS-08 avec 168 affectations. Ces résultats permettent d'identifier les livreurs associés au plus grand nombre de commandes. Une analyse complémentaire des horaires, des distances et de la disponibilité serait nécessaire pour déterminer une éventuelle surcharge de travail.

## Figure 5 — Analyse de la centralité PageRank

> L'algorithme PageRank place le livreur L-TAN-05 en première position avec un score de 49,874, suivi de L-MAR-03 avec 49,619. Ces sommets occupent une position importante dans la structure du réseau étudié. Cependant, l'orientation des arêtes vers les livreurs et les restaurants influence directement leur centralité. Un score élevé ne constitue pas une preuve de fraude ou de retard de livraison.

## Figure 6 — Comparaison GraphFrames et GraphX

> Le calcul des degrés a nécessité 0,6208 seconde avec GraphFrames et 0,1639 seconde avec GraphX. GraphX présente ainsi une accélération de 3,79 fois et une réduction du temps d'exécution de 73,60 % lors de cette expérimentation. Les deux technologies ont produit des résultats identiques sur les 25 510 sommets du graphe, avec zéro différence détectée.

---

# 3. Vérification globale de ton projet

En reprenant ton énoncé initial, voici ton état d'avancement.

| Partie | Fonctionnalité | État |
|---|---|---|
| 1 | Docker Compose | ✅ |
| 1 | Spark Master et deux Workers | ✅ |
| 1 | Kafka avec trois partitions | ✅ |
| 1 | MinIO et bucket lake | ✅ |
| 2 | RDD, map, filter, reduceByKey | ✅ |
| 2 | CA, panier moyen et top restaurants | ✅ |
| 3 | DataFrames et Spark SQL | ✅ |
| 3 | Jointures et UDF | ✅ |
| 3 | Parquet partitionné | ✅ |
| 3 | Explain et comparaison des performances | ✅ |
| 4 | Structured Streaming | ✅ |
| 4 | Console et Bronze | ✅ |
| 4 | Watermark | ✅ |
| 5 | Nettoyage et dédoublonnage | ✅ |
| 5 | Jointure Stream-Static | ✅ |
| 5 | Silver Parquet | ✅ |
| 5 | Tumbling Window | ✅ |
| 5 | Sliding Window | ✅ |
| 5 | Session Window | ✅ |
| 5 | Delta Lake et DESCRIBE HISTORY | ✅ |
| 5 | Reprise des offsets | ✅ |
| 6 | GraphFrames | ✅ |
| 6 | GraphX Scala | ✅ |
| 6 | Motifs et degrés | ✅ |
| 6 | Connected Components | ✅ |
| 6 | PageRank | ✅ |
| 6 | Comparaison des performances | ✅ |
| 6 | Visualisations | ✅ |

Il faudra encore vérifier que tu as conservé toutes les captures obligatoires, notamment les DAG Spark UI, la commande des consumer groups et les comptages Silver avant et après redémarrage.

---

# 4. Étape suivante — Préparer le dépôt GitHub et le README.md

Ton énoncé exige maintenant quatre livrables.

| Livrable | État |
|---|---|
| Code source des six parties | ✅ Terminé |
| Dépôt GitHub ou GitLab avec README | 🔄 À finaliser |
| Rapport PDF de 10 pages maximum | ⏳ À rédiger |
| Soutenance de 10 minutes | ⏳ À préparer |

Nous allons commencer par organiser ton projet pour GitHub.

## Étape 4.1 — Vérifier la structure actuelle

Dans PowerShell, exécute :

```powershell
Get-ChildItem
```

Puis :

```powershell
Get-ChildItem .\work\
```

## Étape 4.2 — Créer un fichier .gitignore

Dans VS Code, à la racine du projet, au même niveau que `docker-compose.yml`, crée un fichier nommé **`.gitignore`**.

Copie le contenu suivant.

```gitignore
# Python
__pycache__/
*.pyc
*.pyo

# Environnements virtuels
venv/
.venv/
env/

# Jupyter
.ipynb_checkpoints/

# Spark
spark-warehouse/
metastore_db/
derby.log
*.class
*.jar

# Fichiers temporaires
*.tmp
*.log
*.bak

# VS Code
.vscode/

# Systeme
.DS_Store
Thumbs.db

# Variables d'environnement
.env

# Donnees internes Docker
minio-data/
kafka-data/
```

Les images de ton dossier `visualisations` resteront incluses dans le dépôt.

## Étape 4.3 — Mettre à jour README.md

Tu possèdes déjà un fichier `README.md` pour le premier jalon. Il faut maintenant le compléter avec les parties 4, 5 et 6.

Voici le contenu complet que tu peux utiliser.

````markdown
# FastFood.ma — Pipeline Big Data avec Apache Spark et Kafka

## Présentation

Projet réalisé dans le cadre du module Écosystème Big Data 2,
en cinquième année à l'EMSI.

Le projet consiste à concevoir un pipeline distribué de traitement
des commandes d'une plateforme fictive de livraison de repas
opérant dans quatre villes marocaines.

- Casablanca
- Rabat
- Marrakech
- Tanger

## Auteurs

- Nom et prénom du premier étudiant
- Nom et prénom du deuxième étudiant

Année universitaire 2026-2027.

## Objectifs

- Déployer un cluster Spark avec Docker Compose.
- Traiter des données historiques avec SparkCore et Spark SQL.
- Produire des événements en temps réel avec Kafka.
- Traiter les événements avec Structured Streaming.
- Construire un Data Lake Bronze, Silver et Gold.
- Stocker les résultats en Parquet et Delta Lake.
- Analyser les relations avec GraphFrames et GraphX.
- Visualiser les résultats avec Matplotlib.

## Technologies

| Technologie | Version |
|---|---|
| Apache Spark | 3.5.3 |
| Apache Kafka | 3.8.0 |
| Python | 3.11 |
| Scala | 2.12 |
| Java | 17 |
| Delta Lake | 3.2.0 |
| GraphFrames | 0.9.3 |
| Hadoop AWS | 3.3.4 |
| Docker Compose | V2 |
| MinIO | Stockage compatible S3 |
| Matplotlib | Visualisation |

## Architecture

Le producteur Python publie les commandes dans le topic Kafka
orders, composé de trois partitions.

Spark Structured Streaming effectue le traitement des événements
et enregistre les résultats dans MinIO.

### Bronze

- Historique des commandes.
- Référentiel des restaurants.
- Événements JSON bruts.

### Silver

- Nettoyage des données.
- Suppression des doublons.
- Enrichissement avec les restaurants.
- Classification des distances.
- Stockage Parquet partitionné par ville et date.

### Gold

- Indicateurs par ville sur des fenêtres de dix minutes.
- Taux d'annulation.
- Sessions des livreurs.
- Table transactionnelle Delta Lake.
- Résultats des analyses GraphFrames et GraphX.

## Prérequis

- Docker Desktop avec moteur Linux.
- Docker Compose V2.
- WSL 2 pour une installation Windows.
- Connexion Internet pour la construction des images.

Les commandes suivantes sont exécutées depuis la racine du projet.

## 1. Démarrage du cluster

```bash
docker compose up -d --build
```

Vérification des conteneurs.

```bash
docker compose ps -a
```

Vérification du topic Kafka.

```bash
docker exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --describe --topic orders
```

Vérification du bucket MinIO.

```bash
docker exec mc mc ls local/
```

## Interfaces disponibles

| Service | Adresse |
|---|---|
| Spark Master | http://localhost:8080 |
| Spark Worker 1 | http://localhost:8081 |
| Spark Worker 2 | http://localhost:8082 |
| Spark UI | http://localhost:4040 |
| MinIO | http://localhost:9001 |
| Jupyter | http://localhost:8888 |

Les identifiants de démonstration MinIO sont configurés dans
docker-compose.yml. Cet environnement est destiné à une utilisation
locale.

## 2. Préparation des données

Les fichiers historiques du projet sont disponibles dans data/.

Pour reproduire les résultats présentés, conserver les données
historiques existantes.

Pour générer un nouvel historique si nécessaire :

```bash
docker exec -it jupyter python producer.py --mode file --n 50000 --out /data/orders_history.jsonl
```

Copie des données vers MinIO.

```bash
docker exec mc mc cp /data/orders_history.jsonl local/lake/bronze/history/orders_history.jsonl

docker exec mc mc cp /data/restaurants.json local/lake/bronze/ref/restaurants.json
```

## 3. Partie 1 — Vérification du cluster

```bash
docker exec -it jupyter python part1_cluster.py
```

## 4. Partie 2 — SparkCore RDD

```bash
docker exec -it jupyter python part2_rdd.py
```

Calculs réalisés :

- Chiffre d'affaires par ville.
- Panier moyen.
- Top cinq restaurants.
- Analyse du lineage et du DAG.

## 5. Partie 3 — Spark SQL et DataFrames

```bash
docker exec -it jupyter python part3_dataframes.py
```

Les traitements comprennent les jointures, les agrégations,
la comparaison des UDF et des expressions natives, l'analyse
du plan d'exécution et le stockage Parquet.

## 6. Partie 4 — Structured Streaming

Terminal 1, lancement du producteur Kafka.

```bash
docker exec -it jupyter python -u producer.py --mode kafka --rate 20
```

Terminal 2, lancement du traitement Spark.

```bash
docker exec -it jupyter python -u part4_streaming.py
```

Vérification de la couche Bronze.

```bash
docker exec mc mc ls --recursive local/lake/bronze/orders_raw/
```

Arrêter le script Spark avec Ctrl+C avant de lancer une autre
application Spark.

## 7. Partie 5 — Pipeline Silver

```bash
docker exec -it jupyter python -u part5_silver.py
```

Après arrêt de la requête Silver, contrôler les données.

```bash
docker exec -it jupyter python check_silver.py
```

### Test de reprise

1. Attendre que Spark ait rattrapé Kafka.
2. Arrêter la requête Silver.
3. Relever les offsets et le nombre de lignes.
4. Laisser le producteur fonctionner pendant deux minutes.
5. Mesurer le retard Kafka.
6. Redémarrer la requête Silver avec le même checkpoint.
7. Vérifier le rattrapage et l'absence de doublons.

```bash
docker exec -it jupyter python check_offsets.py
```

```bash
docker exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server kafka:9092 --all-groups --describe
```

## 8. Partie 5 — Pipeline Gold et Delta Lake

Arrêter Silver après avoir traité suffisamment de données
pour permettre la fermeture des fenêtres temporelles.

```bash
docker exec -it jupyter python part5_gold.py
```

Vérification des indicateurs et de l'historique Delta Lake.

```bash
docker exec -it jupyter python check_gold.py
```

Le traitement Gold utilise AvailableNow et conserve un checkpoint
distinct par agrégation. Il peut être relancé après l'arrivée
de nouvelles données Silver.

## 9. Partie 6 — GraphFrames

```bash
docker exec -it jupyter python part6_graphframes.py
```

## 10. Partie 6 — GraphX Scala

Compilation et exécution du traitement GraphX.

```bash
docker exec -it jupyter bash graphx.sh
```

## 11. Visualisations

```bash
docker exec -it jupyter python part6_visualisation.py
```

Les images sont enregistrées dans work/visualisations/.

## 12. Résultats expérimentaux

| Indicateur | Résultat |
|---|---:|
| Événements historiques | 50 000 |
| Événements historiques nettoyés | 48 989 |
| Commandes uniques historiques | 16 998 |
| Sommets | 25 510 |
| Arêtes | 50 994 |
| Motifs | 16 998 |
| Composantes connexes | 1 |
| Différences de degrés | 0 |
| Temps GraphFrames | 0,6208 s |
| Temps GraphX | 0,1639 s |
| Accélération observée | 3,79 fois |

Les mesures concernent le calcul des degrés sur les mêmes
données mises en cache.

## 13. Visualisations des résultats

### Modélisation du graphe

![Graphe FastFood](work/visualisations/01_graphe_fastfood.png)

### Commandes par ville

![Commandes](work/visualisations/02_commandes_villes.png)

### Top restaurants

![Restaurants](work/visualisations/03_top_restaurants.png)

### Top livreurs

![Livreurs](work/visualisations/04_top_livreurs.png)

### Centralité PageRank

![PageRank](work/visualisations/05_pagerank.png)

### Comparaison des performances

![Performances](work/visualisations/06_performances.png)

## 14. Vérification du Data Lake

```bash
docker exec mc mc ls --recursive local/lake/
```

## 15. Arrêt et redémarrage

Arrêt des conteneurs en conservant leur état.

```bash
docker compose stop
```

Redémarrage des conteneurs existants.

```bash
docker compose start
```

Ne pas supprimer les volumes MinIO ni recréer le broker Kafka
pendant un test de reprise.