
package graphx

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

// Propriétés des sommets
case class Player(name: String, country: String)

// Propriétés des arêtes
case class Match(
                  matchType: String,
                  points: Int,
                  head2HeadCount: Int
                )

object ATPFinals2015 {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ATP Finals 2015 - GraphX")
      .master("local[2]")
      .getOrCreate()

    val sc = spark.sparkContext
    sc.setLogLevel("ERROR")

    try {

      // ==========================================
      // 1. CREATION DES SOMMETS
      // ==========================================

      val players: RDD[(VertexId, Player)] =
        sc.parallelize(Array(
          (1L, Player("Novak Djokovic", "SRB")),
          (3L, Player("Roger Federer", "SUI")),
          (5L, Player("Tomas Berdych", "CZE")),
          (7L, Player("Kei Nishikori", "JPN")),
          (11L, Player("Andy Murray", "GBR")),
          (15L, Player("Stan Wawrinka", "SUI")),
          (17L, Player("Rafael Nadal", "ESP")),
          (19L, Player("David Ferrer", "ESP"))
        ))

      // ==========================================
      // 2. CREATION DES ARETES
      // ==========================================

      val matches: RDD[Edge[Match]] =
        sc.parallelize(Array(

          // Groupe 1
          Edge(1L, 5L, Match("G1", 1, 1)),
          Edge(1L, 7L, Match("G1", 1, 1)),
          Edge(3L, 1L, Match("G1", 1, 1)),
          Edge(3L, 5L, Match("G1", 1, 1)),
          Edge(3L, 7L, Match("G1", 1, 1)),
          Edge(7L, 5L, Match("G1", 1, 1)),

          // Groupe 2
          Edge(11L, 19L, Match("G2", 1, 1)),
          Edge(15L, 11L, Match("G2", 1, 1)),
          Edge(15L, 19L, Match("G2", 1, 1)),
          Edge(17L, 11L, Match("G2", 1, 1)),
          Edge(17L, 15L, Match("G2", 1, 1)),
          Edge(17L, 19L, Match("G2", 1, 1)),

          // Demi-finales
          Edge(3L, 15L, Match("S", 5, 1)),
          Edge(1L, 17L, Match("S", 5, 1)),

          // Finale
          Edge(1L, 3L, Match("F", 11, 1))
        ))

      // ==========================================
      // 3. CONSTRUCTION DU GRAPHE
      // ==========================================

      val graph: Graph[Player, Match] =
        Graph(players, matches)

      // ==========================================
      // 4. VALIDATION INITIALE
      // ==========================================

      println("\n========================================")
      println(" ATP FINALS 2015 - GRAPHX ANALYTICS")
      println("========================================")

      val vertexCount = graph.numVertices
      val edgeCount = graph.numEdges

      val totalPoints =
        graph.edges.map(_.attr.points).sum().toInt

      println(s"Nombre de joueurs : $vertexCount")
      println(s"Nombre de matchs  : $edgeCount")
      println(s"Total des points  : $totalPoints")

      require(vertexCount == 8, "Nombre de joueurs incorrect")
      require(edgeCount == 15, "Nombre de matchs incorrect")
      require(totalPoints == 33, "Total des points incorrect")

      println("\n--- LISTE DES JOUEURS ---")

      graph.vertices.collect().sortBy(_._1).foreach {
        case (id, player) =>
          println(s"$id | ${player.name} | ${player.country}")
      }

      println("\n--- REPARTITION DES MATCHS ---")

      graph.edges
        .map(edge => (edge.attr.matchType, 1))
        .reduceByKey(_ + _)
        .collect()
        .sortBy(_._1)
        .foreach {
          case (matchType, count) =>
            println(s"$matchType : $count matchs")
        }

      println("\nGRAPH INITIALIZATION: SUCCESS")

    } finally {
      spark.stop()
    }
  }
}
