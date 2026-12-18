// Partie 6 (complements) : notions du cours GraphX et Spark SQL non utilisees dans GraphAnalysis.scala.
// Dataset type (case class), vue triplets, subgraph, reverse, joinVertices, collectNeighborIds, triangleCount, GraphLoader.
// Entrees : s3a://lake/silver/trips_clean et s3a://lake/gold/graph_export/{sommets,aretes}.
// Execution : bash scripts/run_graphx_complements.sh
import org.apache.spark.graphx._
import org.apache.spark.sql.SparkSession

case class Trajet(trip_id: String, vehicle_type: String, city: String, status: String,
                  duration_s: Option[Int], price_mad: Option[Double])

object GraphComplements {

  def main(args: Array[String]): Unit = {
    val lake = if (args.nonEmpty) args(0) else "s3a://lake"
    val spark = SparkSession.builder.appName("pedali-graphx-complements").getOrCreate()
    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")
    import spark.implicits._

    println("\n== Dataset type (case class Trajet) ==")
    val trajets = spark.read.parquet(s"$lake/silver/trips_clean")
      .select("trip_id", "vehicle_type", "city", "status", "duration_s", "price_mad")
      .as[Trajet]
    val termines = trajets.filter(t => t.status == "ENDED")
    println(s"trajets termines : ${termines.count()}")
    println(s"trajets de plus de 30 min : ${termines.filter(t => t.duration_s.exists(_ > 1800)).count()}")
    termines.groupByKey(t => t.city)
      .mapGroups((city, ts) => { val l = ts.toList; (city, l.size, l.flatMap(_.price_mad).sum) })
      .collect().sortBy(_._1)
      .foreach { case (city, n, ca) => println(f"$city%-11s $n%5d trajets  CA = $ca%.2f MAD") }

    val vdf = spark.read.parquet(s"$lake/gold/graph_export/sommets").select("id", "city", "zone_type", "capacity")
    val edf = spark.read.parquet(s"$lake/gold/graph_export/aretes").select("src", "dst", "trajets")
    val idMap = vdf.select("id").as[String].rdd.sortBy(identity).zipWithIndex().collectAsMap()
    val bId = sc.broadcast(idMap)

    val vertices = vdf.selectExpr("id", "city", "zone_type", "cast(capacity as long)").as[(String, String, String, Long)].rdd
      .map { case (id, city, zone, cap) => (bId.value(id), (id, city, zone, 0L)) }
    val edges = edf.selectExpr("src", "dst", "cast(trajets as long)").as[(String, String, Long)].rdd
      .map { case (s, d, n) => Edge(bId.value(s), bId.value(d), n) }
    val graph = Graph(vertices, edges).cache()
    println(s"\nGraphe : ${graph.numVertices} sommets, ${graph.numEdges} aretes")

    println("\n== Vue triplets : 5 liaisons les plus frequentees ==")
    graph.triplets.sortBy(t => -t.attr).take(5)
      .foreach(t => println(s"${t.srcAttr._1} (${t.srcAttr._3}) -> ${t.dstAttr._1} (${t.dstAttr._3}) : ${t.attr} trajets"))

    println("\n== subgraph : reseau de Casablanca, liaisons d'au moins 3 trajets ==")
    val casa = graph.subgraph(
      epred = t => t.attr >= 3,
      vpred = (id, attr) => attr._2 == "Casablanca")
    println(s"sous-graphe Casablanca : ${casa.numVertices} sommets, ${casa.numEdges} aretes")

    println("\n== reverse : les departs deviennent des arrivees ==")
    val s005 = bId.value("S-CAS-005")
    val outOrig = graph.outDegrees.lookup(s005).headOption.getOrElse(0)
    val inRev = graph.reverse.inDegrees.lookup(s005).headOption.getOrElse(0)
    println(s"S-CAS-005 : $outOrig voisins sortants dans le graphe, $inRev voisins entrants dans le graphe inverse")

    println("\n== joinVertices : nombre de departs ajoute a chaque station ==")
    val departs = graph.aggregateMessages[Long](c => c.sendToSrc(c.attr), _ + _)
    val withDeparts = graph.joinVertices(departs)((id, attr, n) => (attr._1, attr._2, attr._3, n))
    withDeparts.vertices.map(_._2).sortBy(v => -v._4).take(5)
      .foreach(v => println(s"${v._1} (${v._2}) : ${v._4} departs"))

    println("\n== collectNeighborIds : voisins de S-CAS-005 ==")
    val sortants = graph.collectNeighborIds(EdgeDirection.Out).lookup(s005).head
    val entrants = graph.collectNeighborIds(EdgeDirection.In).lookup(s005).head
    println(s"S-CAS-005 : ${sortants.length} voisins sortants, ${entrants.length} voisins entrants")

    println("\n== triangleCount : triangles par station (sens des aretes ignore) ==")
    val tri = graph.triangleCount().vertices.join(graph.vertices).map { case (_, (n, attr)) => (attr._1, attr._2, n) }.cache()
    println(s"total des triangles : ${tri.map(_._3.toLong).reduce(_ + _) / 3}")
    tri.sortBy(-_._3).take(5).foreach { case (sid, city, n) => println(s"$sid ($city) : $n triangles") }
    val boucle = Seq("S-MAR-003", "S-MAR-007", "S-MAR-009")
    tri.filter(t => boucle.contains(t._1)).collect().sortBy(_._1)
      .foreach { case (sid, _, n) => println(s"boucle touristique $sid : $n triangles") }

    println("\n== GraphLoader : graphe recharge depuis une liste d'aretes texte ==")
    val edgeFile = s"$lake/gold/graph_edge_list"
    val p = new org.apache.hadoop.fs.Path(edgeFile)
    p.getFileSystem(sc.hadoopConfiguration).delete(p, true)
    graph.edges.map(e => s"${e.srcId} ${e.dstId}").saveAsTextFile(edgeFile)
    val loaded = GraphLoader.edgeListFile(sc, edgeFile)
    println(s"graphe charge : ${loaded.numVertices} sommets, ${loaded.numEdges} aretes")
    println(s"composantes connexes : ${loaded.connectedComponents().vertices.map(_._2).distinct().count()}")

    spark.stop()
  }
}
