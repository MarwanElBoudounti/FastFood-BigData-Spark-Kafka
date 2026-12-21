from spark_session import get_spark

from pyspark.sql import functions as F

from pyspark.sql.window import Window

import matplotlib

matplotlib.use("Agg")

import matplotlib.pyplot as plt

from matplotlib.patches import FancyBboxPatch

import os


# ==========================================================
# PARTIE 6 : VISUALISATION DES RESULTATS
# ==========================================================

spark = get_spark("FastFood-Visualisation")

spark.sparkContext.setLogLevel("WARN")


print("\n========================================")
print("FASTFOOD.MA - VISUALISATION")
print("========================================")


# ==========================================================
# 1. Configuration des chemins
# ==========================================================

BASE = "s3a://lake/gold/graph_analysis/"

OUTPUT = "/home/work/visualisations"


os.makedirs(

    OUTPUT,

    exist_ok=True

)


# ==========================================================
# 2. Configuration graphique
# ==========================================================

BLUE = "#2563EB"

GREEN = "#059669"

ORANGE = "#EA580C"

PURPLE = "#7C3AED"

DARK = "#172B4D"

GRAY = "#64748B"

LIGHT = "#F1F5F9"

RED = "#DC2626"


plt.rcParams.update({

    "font.family": "DejaVu Sans",

    "font.size": 11,

    "axes.titlesize": 15,

    "axes.titleweight": "bold",

    "axes.labelsize": 11,

    "axes.spines.top": False,

    "axes.spines.right": False,

    "figure.facecolor": "white",

    "axes.facecolor": "white"

})


# ==========================================================
# 3. Fonction de sauvegarde
# ==========================================================

def save_figure(fig, filename):

    path = os.path.join(

        OUTPUT,

        filename

    )

    fig.savefig(

        path,

        dpi=220,

        bbox_inches="tight",

        facecolor="white"

    )

    plt.close(fig)

    print("Image sauvegardee :", path)


# ==========================================================
# 4. Lecture des donnees MinIO
# ==========================================================

print("\nLecture des donnees GraphFrames et GraphX...")


motifs = spark.read.parquet(

    BASE + "motifs"

)


cities_df = spark.read.parquet(

    BASE + "cities"

)


restaurants = spark.read.parquet(

    BASE + "top_restaurants"

)


couriers = spark.read.parquet(

    BASE + "top_couriers"

)


graphx = spark.read.parquet(

    BASE + "graphx"

)


performances = spark.read.parquet(

    BASE + "performances"

)


print("Donnees chargees avec succes.")


# ==========================================================
# 5. VISUALISATION 1 - GRAPHE FASTFOOD
# ==========================================================

print("\n===== GRAPHE DES RELATIONS =====")


cities = [

    "Casablanca",

    "Rabat",

    "Marrakech",

    "Tanger"

]


# Selection d'un exemple de livraison par ville

window_city = (

    Window

    .partitionBy("city")

    .orderBy("order_id")

)


examples = (

    motifs

    .filter(

        (F.col("status") == "DELIVERED")

        & F.col("courier").isNotNull()

    )

    .withColumn(

        "rn",

        F.row_number().over(window_city)

    )

    .filter(

        F.col("rn") == 1

    )

    .collect()

)


example_by_city = {

    row["city"]: row

    for row in examples

}


fig, axes = plt.subplots(

    2,

    2,

    figsize=(20, 11)

)


def draw_node(ax, x, y, width, height, text, color):

    box = FancyBboxPatch(

        (x - width / 2, y - height / 2),

        width,

        height,

        boxstyle="round,pad=0.012,rounding_size=0.025",

        facecolor=color,

        edgecolor="white",

        linewidth=2,

        zorder=3

    )

    ax.add_patch(box)

    ax.text(

        x,

        y,

        text,

        ha="center",

        va="center",

        color="white",

        fontsize=10,

        fontweight="bold",

        zorder=4

    )


def draw_arrow(ax, start, end, label, label_pos):

    ax.annotate(

        "",

        xy=end,

        xytext=start,

        arrowprops=dict(

            arrowstyle="-|>",

            color=DARK,

            lw=2,

            mutation_scale=18

        ),

        zorder=1

    )

    ax.text(

        label_pos[0],

        label_pos[1],

        label,

        ha="center",

        va="center",

        fontsize=9,

        color=DARK,

        fontweight="bold",

        bbox=dict(

            facecolor="white",

            edgecolor="none",

            pad=2

        ),

        zorder=5

    )


for ax, city in zip(axes.flat, cities):

    ax.set_xlim(0, 1)

    ax.set_ylim(0, 1)

    ax.axis("off")

    ax.set_title(

        city,

        fontsize=17,

        color=DARK,

        fontweight="bold",

        pad=12

    )


    row = example_by_city.get(city)


    if row is None:

        ax.text(

            0.5,

            0.5,

            "Aucune livraison disponible",

            ha="center"

        )

        continue


    customer_id = row["customer"].split(":", 1)[-1]

    order_id = row["order_id"].split(":", 1)[-1]

    restaurant_id = row["restaurant"].split(":", 1)[-1]

    courier_id = row["courier"].split(":", 1)[-1]


    # Client

    draw_node(

        ax,

        0.12,

        0.50,

        0.19,

        0.17,

        "CLIENT\n" + customer_id,

        BLUE

    )


    # Commande

    draw_node(

        ax,

        0.47,

        0.50,

        0.23,

        0.17,

        "COMMANDE\n" + order_id,

        GREEN

    )


    # Restaurant

    draw_node(

        ax,

        0.85,

        0.78,

        0.23,

        0.17,

        "RESTAURANT\n" + restaurant_id,

        ORANGE

    )


    # Livreur

    draw_node(

        ax,

        0.85,

        0.22,

        0.23,

        0.17,

        "LIVREUR\n" + courier_id,

        PURPLE

    )


    # Relation client -> commande

    draw_arrow(

        ax,

        (0.23, 0.50),

        (0.34, 0.50),

        "PLACED",

        (0.285, 0.57)

    )


    # Relation commande -> restaurant

    draw_arrow(

        ax,

        (0.59, 0.57),

        (0.725, 0.73),

        "FROM_RESTAURANT",

        (0.64, 0.78)

    )


    # Relation commande -> livreur

    draw_arrow(

        ax,

        (0.59, 0.43),

        (0.725, 0.27),

        "HANDLED_BY",

        (0.65, 0.22)

    )


    ax.text(

        0.47,

        0.32,

        "Statut : " + row["status"],

        ha="center",

        fontsize=10,

        color=GREEN

    )


fig.suptitle(

    "FastFood.ma | Motifs de livraison par ville",

    fontsize=23,

    fontweight="bold",

    color=DARK

)


fig.text(

    0.5,

    0.015,

    "Un exemple de livraison extrait avec GraphFrames pour chaque ville",

    ha="center",

    fontsize=12,

    color=GRAY

)


fig.tight_layout(

    rect=[0, 0.05, 1, 0.94]

)


save_figure(

    fig,

    "01_graphe_fastfood.png"

)


# ==========================================================
# 6. VISUALISATION 2 - COMMANDES PAR VILLE
# ==========================================================

print("\n===== COMMANDES PAR VILLE =====")


data = (

    cities_df

    .orderBy("city")

    .collect()

)


city_names = [

    row["city"]

    for row in data

]


orders_values = [

    row["nb_commandes"]

    for row in data

]


delivered_values = [

    row["nb_livraisons"]

    for row in data

]


x = list(range(len(city_names)))

width = 0.35


fig, ax = plt.subplots(

    figsize=(12, 7)

)


bars1 = ax.bar(

    [i - width / 2 for i in x],

    orders_values,

    width,

    label="Commandes",

    color=BLUE

)


bars2 = ax.bar(

    [i + width / 2 for i in x],

    delivered_values,

    width,

    label="Livraisons",

    color=GREEN

)


ax.bar_label(

    bars1,

    padding=4,

    fontweight="bold"

)


ax.bar_label(

    bars2,

    padding=4,

    fontweight="bold"

)


ax.set_title(

    "Commandes et livraisons par ville",

    color=DARK,

    pad=20

)


ax.set_ylabel("Nombre de commandes")

ax.set_xlabel("Ville")

ax.set_xticks(x)

ax.set_xticklabels(city_names)

ax.set_ylim(

    0,

    max(orders_values) * 1.22

)


ax.legend(

    loc="upper right",

    frameon=False

)


ax.grid(

    axis="y",

    linestyle="--",

    alpha=0.3

)


ax.set_axisbelow(True)


fig.tight_layout()


save_figure(

    fig,

    "02_commandes_villes.png"

)


# ==========================================================
# 7. VISUALISATION 3 - TOP 10 RESTAURANTS
# ==========================================================

print("\n===== TOP RESTAURANTS =====")


top_restaurants = (

    restaurants

    .orderBy(

        F.desc("inDegree"),

        "id"

    )

    .limit(10)

    .collect()

)


restaurant_names = [

    row["id"].replace("restaurant:", "")

    for row in top_restaurants

]


restaurant_values = [

    row["inDegree"]

    for row in top_restaurants

]


fig, ax = plt.subplots(

    figsize=(12, 7)

)


bars = ax.barh(

    restaurant_names,

    restaurant_values,

    color=[

        ORANGE if i == 0 else BLUE

        for i in range(len(restaurant_names))

    ]

)


ax.invert_yaxis()


ax.bar_label(

    bars,

    padding=5,

    fontweight="bold"

)


ax.set_title(

    "Top 10 des restaurants par nombre de commandes",

    color=DARK,

    pad=20

)


ax.set_xlabel("Nombre de commandes")

ax.set_ylabel("Restaurant")


ax.set_xlim(

    0,

    max(restaurant_values) * 1.15

)


ax.grid(

    axis="x",

    linestyle="--",

    alpha=0.3

)


ax.set_axisbelow(True)


fig.tight_layout()


save_figure(

    fig,

    "03_top_restaurants.png"

)


# ==========================================================
# 8. VISUALISATION 4 - TOP 10 LIVREURS
# ==========================================================

print("\n===== TOP LIVREURS =====")


top_couriers = (

    couriers

    .orderBy(

        F.desc("inDegree"),

        "id"

    )

    .limit(10)

    .collect()

)


courier_names = [

    row["id"].replace("courier:", "")

    for row in top_couriers

]


courier_values = [

    row["inDegree"]

    for row in top_couriers

]


fig, ax = plt.subplots(

    figsize=(12, 7)

)


bars = ax.barh(

    courier_names,

    courier_values,

    color=[

        ORANGE if i == 0 else PURPLE

        for i in range(len(courier_names))

    ]

)


ax.invert_yaxis()


ax.bar_label(

    bars,

    padding=5,

    fontweight="bold"

)


ax.set_title(

    "Top 10 des livreurs par nombre d'affectations",

    color=DARK,

    pad=20

)


ax.set_xlabel("Nombre de commandes associées")

ax.set_ylabel("Livreur")


ax.set_xlim(

    0,

    max(courier_values) * 1.15

)


ax.grid(

    axis="x",

    linestyle="--",

    alpha=0.3

)


ax.set_axisbelow(True)


fig.tight_layout()


save_figure(

    fig,

    "04_top_livreurs.png"

)


# ==========================================================
# 9. VISUALISATION 5 - CENTRALITE PAGERANK
# ==========================================================

print("\n===== CENTRALITE PAGERANK =====")


pagerank_data = (

    graphx

    .orderBy(

        F.desc("pagerank"),

        "id"

    )

    .limit(10)

    .collect()

)


pagerank_names = [

    row["id"]

    for row in pagerank_data

]


pagerank_values = [

    float(row["pagerank"])

    for row in pagerank_data

]


fig, ax = plt.subplots(

    figsize=(13, 8)

)


bars = ax.barh(

    pagerank_names,

    pagerank_values,

    color=GREEN

)


ax.invert_yaxis()


ax.bar_label(

    bars,

    fmt="%.3f",

    padding=5,

    fontweight="bold"

)


ax.set_title(

    "GraphX | Top 10 des sommets selon PageRank",

    color=DARK,

    pad=20

)


ax.set_xlabel("Score PageRank")

ax.set_ylabel("Identifiant du sommet")


ax.set_xlim(

    0,

    max(pagerank_values) * 1.18

)


ax.grid(

    axis="x",

    linestyle="--",

    alpha=0.3

)


ax.set_axisbelow(True)


fig.tight_layout()


save_figure(

    fig,

    "05_pagerank.png"

)


# ==========================================================
# 10. VISUALISATION 6 - PERFORMANCES
# ==========================================================

print("\n===== COMPARAISON DES PERFORMANCES =====")


performance_data = performances.collect()


times = {

    row["technologie"]: float(row["temps_secondes"])

    for row in performance_data

}


technologies = [

    "GraphFrames",

    "GraphX"

]


execution_times = [

    times["GraphFrames"],

    times["GraphX"]

]


ratio = (

    times["GraphFrames"]

    / times["GraphX"]

)


reduction = (

    (

        times["GraphFrames"]

        - times["GraphX"]

    )

    / times["GraphFrames"]

    * 100

)


print(

    "Temps GraphFrames :",

    times["GraphFrames"]

)


print(

    "Temps GraphX :",

    times["GraphX"]

)


print(

    "Facteur acceleration :",

    round(ratio, 2)

)


print(

    "Reduction du temps :",

    round(reduction, 2),

    "%"

)


fig, ax = plt.subplots(

    figsize=(10, 7)

)


bars = ax.bar(

    technologies,

    execution_times,

    color=[BLUE, GREEN],

    width=0.5

)


ax.bar_label(

    bars,

    fmt="%.4f s",

    padding=5,

    fontsize=14,

    fontweight="bold"

)


ax.set_title(

    "Temps de calcul des degrés",

    fontsize=18,

    color=DARK,

    pad=25

)


ax.set_ylabel("Temps d'exécution en secondes")


ax.set_ylim(

    0,

    max(execution_times) * 1.3

)


ax.grid(

    axis="y",

    linestyle="--",

    alpha=0.3

)


ax.set_axisbelow(True)


fig.text(

    0.5,

    0.02,

    f"Accélération observée : {ratio:.2f}x"

    f"     |     Réduction du temps : {reduction:.2f} %",

    ha="center",

    fontsize=12,

    color=DARK,

    fontweight="bold"

)


fig.tight_layout(

    rect=[0, 0.06, 1, 1]

)


save_figure(

    fig,

    "06_performances.png"

)


# ==========================================================
# 11. RESUME FINAL
# ==========================================================

print("\n========================================")
print("VISUALISATIONS GENEREES AVEC SUCCES")
print("========================================")

print("1. Graphe FastFood")

print("2. Commandes par ville")

print("3. Top restaurants")

print("4. Top livreurs")

print("5. Centralite PageRank")

print("6. Comparaison des performances")

print("Dossier :", OUTPUT)

print("========================================")


spark.stop()