import org.apache.spark.graphx._

import org.apache.spark.sql.SparkSession

import org.apache.spark.sql.functions._


object GraphJob {

  def main(args: Array[String]): Unit = {


    // ======================================================
    // 1. Creation de la SparkSession
    // ======================================================

    val spark = SparkSession.builder()

      .appName("FastFood-Part6-GraphX")

      .getOrCreate()


    spark.sparkContext.setLogLevel("WARN")


    import spark.implicits._


    println("\n========================================")
    println("FASTFOOD.MA - GRAPHX SCALA")
    println("========================================")

    println("Version Spark : " + spark.version)

    println(

      "Master : " + spark.sparkContext.master

    )

    println(

      "Parallelisme : " +

      spark.sparkContext.defaultParallelism

    )

    println("========================================")


    // ======================================================
    // 2. Configuration des chemins MinIO
    // ======================================================

    val base = "s3a://lake/gold/graph_analysis/"


    // ======================================================
    // 3. Lecture des sommets GraphFrames
    // ======================================================

    val verticesDF = spark.read

      .parquet(base + "vertices")

      .cache()


    println("\n===== SOMMETS GRAPHFRAMES =====")


    verticesDF.printSchema()

    verticesDF.show(10, false)


    val nbVerticesSource = verticesDF.count()


    println(

      "Nombre de sommets source : " +

      nbVerticesSource

    )


    // ======================================================
    // 4. Lecture des aretes GraphFrames
    // ======================================================

    val edgesDF = spark.read

      .parquet(base + "edges")

      .cache()


    println("\n===== ARETES GRAPHFRAMES =====")


    edgesDF.printSchema()

    edgesDF.show(10, false)


    val nbEdgesSource = edgesDF.count()


    println(

      "Nombre d'aretes source : " +

      nbEdgesSource

    )


    // ======================================================
    // 5. Verification des identifiants
    // ======================================================

    val uniqueIds = verticesDF

      .select("id")

      .distinct()

      .count()


    require(

      uniqueIds == nbVerticesSource,

      "Erreur : identifiants de sommets dupliques"

    )


    require(

      verticesDF.filter($"id".isNull).count() == 0,

      "Erreur : identifiants de sommets manquants"

    )


    println("Verification des identifiants : OK")


    // ======================================================
    // 6. Conversion des identifiants String en Long
    // ======================================================

    val mapping = verticesDF

      .select("id")

      .as[String]

      .rdd

      .sortBy(x => x)

      .zipWithIndex()

      .toDF("id", "vid")

      .cache()


    println("\n===== MAPPING STRING VERS LONG =====")


    mapping.show(20, false)


    println(

      "Nombre d'identifiants convertis : " +

      mapping.count()

    )


    // Sauvegarde de la correspondance

    mapping.write

      .mode("overwrite")

      .parquet(base + "mapping")


    // ======================================================
    // 7. Creation du RDD des sommets
    // ======================================================

    val verticesRDD = mapping

      .select(

        "vid",

        "id"

      )

      .as[(Long, String)]

      .rdd


    println("\n===== VERTICES RDD =====")


    verticesRDD.take(5).foreach(println)


    // ======================================================
    // 8. Conversion des sources et destinations
    // ======================================================

    val sourceMapping = mapping.select(

      $"id".as("src"),

      $"vid".as("sourceId")

    )


    val destinationMapping = mapping.select(

      $"id".as("dst"),

      $"vid".as("destinationId")

    )


    val edgesNumeric = edgesDF

      .join(

        sourceMapping,

        Seq("src"),

        "inner"

      )

      .join(

        destinationMapping,

        Seq("dst"),

        "inner"

      )

      .select(

        "sourceId",

        "destinationId",

        "relationship"

      )

      .cache()


    println("\n===== ARETES NUMERIQUES =====")


    edgesNumeric.show(10, false)


    require(

      edgesNumeric.count() == nbEdgesSource,

      "Erreur : certaines aretes ont perdu leurs sommets"

    )


    // ======================================================
    // 9. Creation du RDD des aretes
    // ======================================================

    val edgesRDD = edgesNumeric

      .as[(Long, Long, String)]

      .rdd

      .map {

        case (src, dst, relation) =>

          Edge(src, dst, relation)

      }


    println("\n===== EDGES RDD =====")


    edgesRDD.take(5).foreach(println)


    // ======================================================
    // 10. Creation du graphe GraphX
    // ======================================================

    val graph = Graph(

      verticesRDD,

      edgesRDD

    ).cache()


    val nbVertices = graph.vertices.count()

    val nbEdges = graph.edges.count()


    println("\n========================================")
    println("GRAPHE GRAPHX CREE")
    println("========================================")

    println("Nombre de sommets : " + nbVertices)

    println("Nombre d'aretes : " + nbEdges)

    println("========================================")


    // Verification avec les donnees sources

    require(

      nbVertices == nbVerticesSource,

      "Nombre de sommets incorrect"

    )


    require(

      nbEdges == nbEdgesSource,

      "Nombre d'aretes incorrect"

    )


    // ======================================================
    // 11. Calcul des degres
    // ======================================================

    println("\n===== CALCUL DES DEGRES GRAPHX =====")


    val startTime = System.nanoTime()


    val degrees = graph.degrees.cache()


    val nbDegrees = degrees.count()


    val duration = (

      System.nanoTime() - startTime

    ) / 1e9


    println(

      "Nombre de sommets de degre non nul : " +

      nbDegrees

    )


    println(

      "Temps de calcul GraphX : " +

      duration +

      " secondes"

    )


    // ======================================================
    // 12. Degres entrants et sortants
    // ======================================================

    val inDegrees = graph.inDegrees

      .toDF(

        "vid",

        "inDegree"

      )


    val outDegrees = graph.outDegrees

      .toDF(

        "vid",

        "outDegree"

      )


    val graphxDegrees = mapping

      .join(

        degrees.toDF(

          "vid",

          "degree_graphx"

        ),

        Seq("vid"),

        "left"

      )

      .join(

        inDegrees,

        Seq("vid"),

        "left"

      )

      .join(

        outDegrees,

        Seq("vid"),

        "left"

      )

      .na.fill(

        0,

        Seq(

          "degree_graphx",

          "inDegree",

          "outDegree"

        )

      )

      .cache()


    println("\n===== DEGRES GRAPHX =====")


    graphxDegrees

      .orderBy(

        desc("degree_graphx"),

        asc("id")

      )

      .show(20, false)


    // ======================================================
    // 13. Top restaurants
    // ======================================================

    println("\n===== TOP 10 RESTAURANTS GRAPHX =====")


    graphxDegrees

      .filter(

        $"id".startsWith("restaurant:")

      )

      .orderBy(

        desc("inDegree"),

        asc("id")

      )

      .show(10, false)


    // ======================================================
    // 14. Top livreurs
    // ======================================================

    println("\n===== TOP 10 LIVREURS GRAPHX =====")


    graphxDegrees

      .filter(

        $"id".startsWith("courier:")

      )

      .orderBy(

        desc("inDegree"),

        asc("id")

      )

      .show(10, false)


    // ======================================================
    // 15. Connected Components
    // ======================================================

    println("\n========================================")
    println("CONNECTED COMPONENTS")
    println("========================================")


    val startCC = System.nanoTime()


    val components = graph

      .connectedComponents()

      .vertices

      .toDF(

        "vid",

        "component"

      )

      .cache()


    val nbComponents = components

      .select("component")

      .distinct()

      .count()


    val durationCC = (

      System.nanoTime() - startCC

    ) / 1e9


    println(

      "Nombre de composantes connexes : " +

      nbComponents

    )


    println(

      "Temps Connected Components : " +

      durationCC +

      " secondes"

    )


    components

      .groupBy("component")

      .count()

      .orderBy(desc("count"))

      .show(20, false)


    // ======================================================
    // 16. Calcul du PageRank
    // ======================================================

    println("\n========================================")
    println("CALCUL DU PAGERANK")
    println("========================================")


    val startPR = System.nanoTime()


    val pageRankDF = graph

      .pageRank(0.0001)

      .vertices

      .toDF(

        "vid",

        "pagerank"

      )

      .cache()


    val nbPageRank = pageRankDF.count()


    val durationPR = (

      System.nanoTime() - startPR

    ) / 1e9


    println(

      "Nombre de scores PageRank : " +

      nbPageRank

    )


    println(

      "Temps PageRank : " +

      durationPR +

      " secondes"

    )


    // ======================================================
    // 17. Regroupement des metriques
    // ======================================================

    val metrics = graphxDegrees

      .join(

        components,

        Seq("vid")

      )

      .join(

        pageRankDF,

        Seq("vid")

      )

      .cache()


    println("\n===== TOP 20 PAGERANK =====")


    metrics

      .orderBy(

        desc("pagerank"),

        asc("id")

      )

      .show(20, false)


    // ======================================================
    // 18. PageRank des restaurants
    // ======================================================

    println("\n===== PAGERANK RESTAURANTS =====")


    metrics

      .filter(

        $"id".startsWith("restaurant:")

      )

      .orderBy(

        desc("pagerank")

      )

      .show(10, false)


    // ======================================================
    // 19. PageRank des livreurs
    // ======================================================

    println("\n===== PAGERANK LIVREURS =====")


    metrics

      .filter(

        $"id".startsWith("courier:")

      )

      .orderBy(

        desc("pagerank")

      )

      .show(10, false)


    // ======================================================
    // 20. Lecture des degres GraphFrames
    // ======================================================

    val graphframesDegrees = spark.read

      .parquet(base + "degrees")

      .select(

        $"id",

        $"degree".as("degree_graphframes")

      )


    // ======================================================
    // 21. Comparaison GraphX et GraphFrames
    // ======================================================

    val comparison = graphxDegrees

      .join(

        graphframesDegrees,

        Seq("id"),

        "full"

      )

      .withColumn(

        "difference",

        abs(

          $"degree_graphx" -

          $"degree_graphframes"

        )

      )

      .cache()


    println("\n========================================")
    println("COMPARAISON GRAPHX ET GRAPHFRAMES")
    println("========================================")


    comparison.select(

      "id",

      "degree_graphx",

      "degree_graphframes",

      "difference"

    )

    .orderBy(

      desc("degree_graphx"),

      asc("id")

    )

    .show(20, false)


    val differences = comparison.filter(

      $"degree_graphx".isNull ||

      $"degree_graphframes".isNull ||

      ($"degree_graphx" =!= $"degree_graphframes")

    )


    val nbDifferences = differences.count()


    println(

      "Nombre de sommets compares : " +

      comparison.count()

    )


    println(

      "Nombre de differences : " +

      nbDifferences

    )


    if (nbDifferences == 0) {

      println(

        "SUCCES : GraphX et GraphFrames " +

        "donnent les memes degres."

      )

    } else {

      println(

        "ATTENTION : differences detectees."

      )

      differences.show(20, false)

    }


    // ======================================================
    // 22. Comparaison des performances
    // ======================================================

    // Temps mesure sur ton execution GraphFrames

    val graphframesTime = 0.6208


    println("\n========================================")
    println("COMPARAISON DES PERFORMANCES")
    println("========================================")


    println(

      "Temps GraphFrames : " +

      graphframesTime +

      " secondes"

    )


    println(

      "Temps GraphX : " +

      duration +

      " secondes"

    )


    if (duration > 0) {

      println(

        "Rapport temps GraphFrames / GraphX : " +

        (graphframesTime / duration)

      )

    }


    val performances = Seq(

      ("GraphFrames", graphframesTime),

      ("GraphX", duration)

    ).toDF(

      "technologie",

      "temps_secondes"

    )


    performances.show(false)


    // ======================================================
    // 23. Export Parquet dans MinIO
    // ======================================================

    println("\n========================================")
    println("EXPORT DES RESULTATS GRAPHX")
    println("========================================")


    graphxDegrees.write

      .mode("overwrite")

      .parquet(base + "graphx_degrees")


    println("Export graphx_degrees termine.")


    components.write

      .mode("overwrite")

      .parquet(base + "components")


    println("Export components termine.")


    pageRankDF.write

      .mode("overwrite")

      .parquet(base + "pagerank")


    println("Export pagerank termine.")


    metrics.write

      .mode("overwrite")

      .parquet(base + "graphx")


    println("Export graphx termine.")


    comparison.write

      .mode("overwrite")

      .parquet(base + "comparison")


    println("Export comparison termine.")


    performances.write

      .mode("overwrite")

      .parquet(base + "performances")


    println("Export performances termine.")


    // ======================================================
    // 24. Resume final
    // ======================================================

    println("\n========================================")
    println("RESULTATS FINAUX GRAPHX")
    println("========================================")

    println("Nombre de sommets : " + nbVertices)

    println("Nombre d'aretes : " + nbEdges)

    println("Nombre de composantes : " + nbComponents)

    println("Nombre de differences : " + nbDifferences)

    println("Temps GraphFrames : " + graphframesTime)

    println("Temps GraphX : " + duration)

    println("Temps Connected Components : " + durationCC)

    println("Temps PageRank : " + durationPR)

    println("Destination : " + base)

    println("========================================")


    require(

      nbDifferences == 0,

      "Les degres GraphX et GraphFrames different"

    )


    println("GRAPHX TERMINE AVEC SUCCES")


    spark.stop()

  }

}