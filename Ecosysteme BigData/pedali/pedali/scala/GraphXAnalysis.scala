// Partie 6 - Analyse du graphe stations-trajets avec GraphX (API RDD, Scala 2.12, Spark 3.5.3).
// Lancement (depuis le conteneur jupyter) :  bash scripts/run_graphx.sh
// Entrees  : lake/gold/graph_input/{vertices,edges,landmarks} (Parquet, ecrits par partie6_graphframes.py)
// Sorties  : lake/gold/graph_analysis/result_type=graphx_*/city=<ville>/
import org.apache.spark.graphx._
import org.apache.spark.graphx.lib.ShortestPaths
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object GraphXAnalysis {
  def main(args: Array[String]): Unit = {
    val spark = SparkSession.builder.appName("Pedali-Partie6-GraphX").getOrCreate()
    import spark.implicits._
    spark.sparkContext.setLogLevel("WARN")

    val lake = sys.env.getOrElse("LAKE_URI", "s3a://lake")
    val in   = s"$lake/gold/graph_input"
    val out  = s"$lake/gold/graph_analysis"
    val iters = 20
    val timings = scala.collection.mutable.ArrayBuffer[(String, Double, Long, Long, Option[Int])]()

    def timed[T](algo: String, nodes: Long, edges: Long, it: Option[Int] = None)(f: => T): T = {
      val t0 = System.nanoTime(); val r = f
      val dt = (System.nanoTime() - t0) / 1e9
      timings += ((algo, math.round(dt * 1000) / 1000.0, nodes, edges, it))
      println(f"[TEMPS] GraphX $algo%-24s $dt%.2f s"); r
    }
    def save(df: DataFrame, rtype: String): Unit = {
      df.write.mode("overwrite").partitionBy("city").parquet(s"$out/result_type=$rtype")
      println(s"[gold] result_type=$rtype: ${df.count()} lignes")
    }

    // ---- 1. Chargement et VertexId numerique unique (Long) par station -----------------------------------
    val vdf = spark.read.parquet(s"$in/vertices").cache()
    val edf = spark.read.parquet(s"$in/edges").cache()
    val lmdf = spark.read.parquet(s"$in/landmarks")
    // zipWithIndex sur les identifiants tries -> numerotation deterministe 0..N-1
    val idx = vdf.select("id").as[String].rdd.distinct().sortBy(identity).zipWithIndex().toDF("id", "vid").cache()

    val verticesRDD: RDD[(VertexId, (String, String, String, Int))] =
      vdf.join(idx, "id").select($"vid", $"id", $"city", $"zone_type", $"capacity").rdd
         .map(r => (r.getLong(0), (r.getString(1), r.getString(2), r.getString(3), r.getInt(4))))
    val edgesRDD: RDD[Edge[Long]] =
      edf.join(idx.withColumnRenamed("id", "src").withColumnRenamed("vid", "svid"), "src")
         .join(idx.withColumnRenamed("id", "dst").withColumnRenamed("vid", "dvid"), "dst")
         .select($"svid", $"dvid", $"n_trips").rdd
         .map(r => Edge(r.getLong(0), r.getLong(1), r.getLong(2)))   // attribut d'arete = nombre de trajets

    val graph = Graph(verticesRDD, edgesRDD).cache()
    val nV = graph.numVertices; val nE = graph.numEdges
    println(s"GraphX : $nV sommets, $nE aretes (Graph[(station, ville, zone, capacite), nb_trajets])")

    // tables de correspondance reutilisees pour ecrire les resultats (vid -> station, ville)
    val meta = verticesRDD.map { case (vid, (id, city, zone, cap)) => (vid, id, city) }.toDF("vid", "station_id", "city")

    // ---- 2. Degres ------------------------------------------------------------------------------------------
    val (inDeg, outDeg, deg) = timed("degrees", nV, nE) {
      val i = graph.inDegrees.cache(); val o = graph.outDegrees.cache(); val d = graph.degrees.cache()
      i.count(); o.count(); d.count(); (i, o, d)
    }
    // degres ponderes par le nombre de trajets (aggregateMessages)
    val (inTrips, outTrips) = timed("weighted degrees", nV, nE) {
      val i = graph.aggregateMessages[Long](c => c.sendToDst(c.attr), _ + _).cache()
      val o = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _).cache()
      i.count(); o.count(); (i, o)
    }
    val degDF = meta
      .join(inDeg.toDF("vid", "inDegree"), Seq("vid"), "left").join(outDeg.toDF("vid", "outDegree"), Seq("vid"), "left")
      .join(deg.toDF("vid", "degree"), Seq("vid"), "left")
      .join(inTrips.toDF("vid", "in_trips"), Seq("vid"), "left").join(outTrips.toDF("vid", "out_trips"), Seq("vid"), "left")
      .na.fill(0).drop("vid")

    // ---- 3. PageRank (statique, 20 iterations, resetProb 0.15 = memes parametres que GraphFrames) -----------
    val pr = timed("staticPageRank", nV, nE, Some(iters)) {
      val r = graph.staticPageRank(iters, 0.15).vertices.cache(); r.count(); r
    }
    val prDF = meta.join(pr.toDF("vid", "pagerank"), "vid").drop("vid")
    // PageRank dynamique (convergence tol = 1e-4) pour information
    timed("pageRank (tol=1e-4)", nV, nE) { val r = graph.pageRank(0.0001).vertices; r.count() }

    // ---- 4. Composantes connexes ------------------------------------------------------------------------------
    val cc = timed("connectedComponents", nV, nE) { val r = graph.connectedComponents().vertices.cache(); r.count(); r }
    val ccDF = meta.join(cc.toDF("vid", "component_vid"), "vid")
      .join(meta.select($"vid".as("component_vid"), $"station_id".as("component")), "component_vid")
      .drop("vid", "component_vid")

    // ---- 5. Plus courts chemins vers la gare principale de chaque ville ----------------------------------------
    val lmIds: Seq[VertexId] = lmdf.join(idx, "id").select("vid").as[Long].collect().toSeq
    val sp = timed("shortestPaths", nV, nE) { val r = ShortestPaths.run(graph, lmIds).vertices.cache(); r.count(); r }
    val lmNames = lmdf.join(idx, "id").select($"vid".as("lm_vid"), $"id".as("landmark"))
    val spDF = meta.join(
        sp.flatMap { case (vid, m) => m.map { case (lm, d) => (vid, lm, d) } }.toDF("vid", "lm_vid", "hops"), "vid")
      .join(lmNames, "lm_vid").drop("vid", "lm_vid")

    // ---- 6. Exports + temps ---------------------------------------------------------------------------------
    save(degDF, "graphx_degrees")
    save(prDF, "graphx_pagerank")
    save(ccDF, "graphx_components")
    save(spDF, "graphx_shortest_paths")
    val tdf = timings.map { case (a, s, n, e, it) => ("GraphX", a, s, n, e, it.getOrElse(-1), "ALL") }
      .toDF("engine", "algo", "seconds", "nodes", "edges", "iterations", "city")
    save(tdf, "graphx_timings")

    println("\n== PageRank GraphX : top 8 ==")
    prDF.orderBy(desc("pagerank")).show(8, false)
    println("== Composantes connexes par ville ==")
    ccDF.groupBy("city").agg(countDistinct("component").as("composantes")).show()
    println("== Resume des temps GraphX ==")
    timings.foreach { case (a, s, _, _, _) => println(f"$a%-28s$s%8.2f s") }
    spark.stop()
  }
}

GraphXAnalysis.main(Array())
System.exit(0)
