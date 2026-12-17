
package graphx

import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx._
import org.apache.spark.rdd.RDD

// ==========================================
// DATA MODELS
// ==========================================

case class Player(
                   name: String,
                   country: String
                 )

case class Match(
                  matchType: String,
                  points: Int,
                  head2HeadCount: Int
                )

object ATPFinals2015 {

  def main(args: Array[String]): Unit = {

    // ==========================================
    // 1. SPARK INITIALIZATION
    // ==========================================

    val spark = SparkSession.builder()
      .appName("ATP Finals 2015 - GraphX")
      .master("local[2]")
      .getOrCreate()

    val sc = spark.sparkContext

    sc.setLogLevel("ERROR")

    var passedTests = 0

    def section(title: String): Unit = {
      println("\n" + "=" * 65)
      println(title)
      println("=" * 65)
    }

    def validate(question: String, condition: Boolean): Unit = {
      require(condition, s"$question: VALIDATION FAILED")
      passedTests += 1
      println(s"\n$question: SUCCESS")
    }

    try {

      // ==========================================
      // 2. PLAYERS - VERTICES
      // ==========================================

      val players: RDD[(VertexId, Player)] =
        sc.parallelize(Seq(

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
      // 3. MATCHES - DIRECTED EDGES
      // Source = Winner
      // Destination = Loser
      // ==========================================

      val matches: RDD[Edge[Match]] =
        sc.parallelize(Seq(

          // GROUP 1
          Edge(1L, 5L, Match("G1", 1, 1)),
          Edge(1L, 7L, Match("G1", 1, 1)),
          Edge(3L, 1L, Match("G1", 1, 1)),
          Edge(3L, 5L, Match("G1", 1, 1)),
          Edge(3L, 7L, Match("G1", 1, 1)),
          Edge(7L, 5L, Match("G1", 1, 1)),

          // GROUP 2
          Edge(11L, 19L, Match("G2", 1, 1)),
          Edge(15L, 11L, Match("G2", 1, 1)),
          Edge(15L, 19L, Match("G2", 1, 1)),
          Edge(17L, 11L, Match("G2", 1, 1)),
          Edge(17L, 15L, Match("G2", 1, 1)),
          Edge(17L, 19L, Match("G2", 1, 1)),

          // SEMI-FINALS
          Edge(3L, 15L, Match("S", 5, 1)),
          Edge(1L, 17L, Match("S", 5, 1)),

          // FINAL
          Edge(1L, 3L, Match("F", 11, 1))

        ))

      // ==========================================
      // 4. GRAPH CONSTRUCTION
      // ==========================================

      val graph: Graph[Player, Match] =
        Graph(players, matches).cache()

      val numberOfPlayers = graph.numVertices
      val numberOfMatches = graph.numEdges

      val totalPoints =
        graph.edges.map(_.attr.points).sum().toInt

      val phaseCounts = graph.edges
        .map(edge => (edge.attr.matchType, 1))
        .reduceByKey(_ + _)
        .collect()
        .toMap

      val playerNames = graph.vertices
        .mapValues(_.name)
        .collect()
        .toMap

      section("ATP FINALS 2015 - GRAPHX ANALYTICS")

      println(s"Nombre de joueurs : $numberOfPlayers")
      println(s"Nombre de matchs  : $numberOfMatches")
      println(s"Total des points  : $totalPoints")

      println("\n--- LISTE DES JOUEURS ---")

      graph.vertices.collect().sortBy(_._1).foreach {
        case (id, player) =>
          println(s"$id | ${player.name} | ${player.country}")
      }

      println("\n--- REPARTITION DES MATCHS ---")

      phaseCounts.toSeq.sortBy(_._1).foreach {
        case (phase, count) =>
          println(s"$phase : $count match(s)")
      }

      require(numberOfPlayers == 8)
      require(numberOfMatches == 15)
      require(totalPoints == 33)

      require(phaseCounts == Map(
        "G1" -> 6,
        "G2" -> 6,
        "S" -> 2,
        "F" -> 1
      ))

      println("\nGRAPH INITIALIZATION: SUCCESS")

      // ==========================================
      // Q1. DETAILS DE TOUS LES MATCHS
      // ==========================================

      section("Q1 - DETAILS DE TOUS LES MATCHS")

      val matchDetails = graph.triplets.collect()

      matchDetails.zipWithIndex.foreach {
        case (triplet, index) =>

          println(s"\nMatch N°${index + 1}")

          println(s"Vainqueur ID  : ${triplet.srcId}")
          println(s"Vainqueur     : ${triplet.srcAttr.name}")
          println(s"Pays          : ${triplet.srcAttr.country}")

          println(s"Perdant ID    : ${triplet.dstId}")
          println(s"Perdant       : ${triplet.dstAttr.name}")
          println(s"Pays          : ${triplet.dstAttr.country}")

          println(s"Type de match : ${triplet.attr.matchType}")
          println(s"Points        : ${triplet.attr.points}")
          println(s"Head-to-Head  : ${triplet.attr.head2HeadCount}")

          println("-" * 45)
      }

      println(s"\nTotal des matchs affiches : ${matchDetails.length}")

      validate("Q1", matchDetails.length == 15)

      // ==========================================
      // Q2. RESULTATS DES RENCONTRES
      // ==========================================

      section("Q2 - RESULTATS DES RENCONTRES")

      val matchResults = graph.triplets.map { triplet =>

        val winner = triplet.srcAttr.name
        val loser = triplet.dstAttr.name
        val matchType = triplet.attr.matchType

        s"$winner a battu $loser lors du match $matchType"

      }.collect()

      matchResults.foreach(println)

      println(s"\nTotal des resultats : ${matchResults.length}")

      validate("Q2", matchResults.length == 15)

      // ==========================================
      // REUSABLE FUNCTION - PHASE RANKING
      // ==========================================

      def phaseRanking(phase: String): Array[(String, Int)] = {

        graph.triplets
          .filter(_.attr.matchType == phase)
          .map(triplet => (
            triplet.srcId,
            triplet.attr.points
          ))
          .reduceByKey(_ + _)
          .join(graph.vertices)
          .map {
            case (_, (points, player)) =>
              (player.name, points)
          }
          .sortBy {
            case (name, points) => (-points, name)
          }
          .collect()

      }

      def printRanking(ranking: Array[(String, Int)]): Unit = {

        ranking.zipWithIndex.foreach {
          case ((name, points), index) =>
            println(s"${index + 1}. $name : $points point(s)")
        }

      }

      // ==========================================
      // Q3. GROUPE 1
      // ==========================================

      section("Q3 - CLASSEMENT DU GROUPE 1")

      val group1Ranking = phaseRanking("G1")

      printRanking(group1Ranking)

      val group1Total = group1Ranking.map(_._2).sum

      println(s"\nTotal des points G1 : $group1Total")

      validate("Q3",

        group1Ranking.toMap == Map(
          "Roger Federer" -> 3,
          "Novak Djokovic" -> 2,
          "Kei Nishikori" -> 1
        ) && group1Total == 6

      )

      // ==========================================
      // Q4. GROUPE 2
      // ==========================================

      section("Q4 - CLASSEMENT DU GROUPE 2")

      val group2Ranking = phaseRanking("G2")

      printRanking(group2Ranking)

      val group2Total = group2Ranking.map(_._2).sum

      println(s"\nTotal des points G2 : $group2Total")

      validate("Q4",

        group2Ranking.toMap == Map(
          "Rafael Nadal" -> 3,
          "Stan Wawrinka" -> 2,
          "Andy Murray" -> 1
        ) && group2Total == 6

      )

      // ==========================================
      // Q5. VAINQUEURS DES DEMI-FINALES
      // ==========================================

      section("Q5 - VAINQUEURS DES DEMI-FINALES")

      val semiFinals = graph.triplets
        .filter(_.attr.matchType == "S")
        .map(triplet => (
          triplet.srcAttr.name,
          triplet.dstAttr.name,
          triplet.attr.points
        ))
        .collect()
        .sortBy(_._1)

      semiFinals.foreach {
        case (winner, loser, points) =>

          println(s"$winner a battu $loser")
          println(s"Points gagnes : $points")
          println("-" * 45)
      }

      validate("Q5",

        semiFinals.toSet == Set(
          ("Novak Djokovic", "Rafael Nadal", 5),
          ("Roger Federer", "Stan Wawrinka", 5)
        )

      )

      // ==========================================
      // Q6. VAINQUEUR DE LA FINALE
      // ==========================================

      section("Q6 - VAINQUEUR DE LA FINALE")

      val finalMatch = graph.triplets
        .filter(_.attr.matchType == "F")
        .map(triplet => (
          triplet.srcAttr.name,
          triplet.dstAttr.name,
          triplet.attr.points
        ))
        .collect()

      finalMatch.foreach {
        case (winner, loser, points) =>

          println(s"Vainqueur : $winner")
          println(s"Finaliste : $loser")
          println(s"Points    : $points")

      }

      validate("Q6",

        finalMatch.toList == List(
          ("Novak Djokovic", "Roger Federer", 11)
        )

      )

      // ==========================================
      // Q7. TOTAL DES POINTS PAR JOUEUR
      // ==========================================

      section("Q7 - CLASSEMENT GENERAL PAR POINTS")

      val pointsByPlayer = graph.edges

        .map(edge => (
          edge.srcId,
          edge.attr.points
        ))

        .reduceByKey(_ + _)

      // Left outer join includes players with zero points.

      val totalPointsByPlayer = graph.vertices

        .leftOuterJoin(pointsByPlayer)

        .map {
          case (id, (player, points)) =>

            (id, player, points.getOrElse(0))

        }

        .cache()

      val tournamentRanking = totalPointsByPlayer

        .sortBy {
          case (_, player, points) =>
            (-points, player.name)
        }

        .collect()

      tournamentRanking.zipWithIndex.foreach {
        case ((_, player, points), index) =>

          println(
            s"${index + 1}. ${player.name} " +
              s"(${player.country}) : $points point(s)"
          )

      }

      val rankingTotal =
        tournamentRanking.map(_._3).sum

      println(s"\nTotal des points distribues : $rankingTotal")

      val expectedPoints = Map(
        "Novak Djokovic" -> 18,
        "Roger Federer" -> 8,
        "Rafael Nadal" -> 3,
        "Stan Wawrinka" -> 2,
        "Andy Murray" -> 1,
        "Kei Nishikori" -> 1,
        "Tomas Berdych" -> 0,
        "David Ferrer" -> 0
      )

      val actualPoints = tournamentRanking.map {
        case (_, player, points) =>
          (player.name, points)
      }.toMap

      validate("Q7",

        tournamentRanking.length == 8 &&
          rankingTotal == 33 &&
          actualPoints == expectedPoints

      )

      // ==========================================
      // Q8. VAINQUEUR DU TOURNOI
      // ==========================================

      section("Q8 - VAINQUEUR DU TOURNOI")

      val champion = totalPointsByPlayer.max()(
        Ordering.by[(VertexId, Player, Int), Int](_._3)
      )

      println(s"Champion    : ${champion._2.name}")
      println(s"Nationalite : ${champion._2.country}")
      println(s"Points      : ${champion._3}")

      validate("Q8",

        champion._1 == 1L &&
          champion._3 == 18

      )

      // ==========================================
      // Q9. RENCONTRES REPETEES
      // ==========================================

      section("Q9 - JOUEURS RENCONTRES PLUSIEURS FOIS")

      // Normalize the pair to ignore edge direction.
      // (A, B) and (B, A) become the same pair.

      val repeatedMatches = graph.edges

        .map { edge =>

          val first = math.min(edge.srcId, edge.dstId)
          val second = math.max(edge.srcId, edge.dstId)

          ((first, second), 1)

        }

        .reduceByKey(_ + _)

        .filter {
          case (_, count) => count > 1
        }

        .sortBy {
          case ((first, second), count) =>
            (-count, first, second)
        }

        .collect()

      if (repeatedMatches.isEmpty) {

        println("Aucune rencontre repetee.")

      } else {

        repeatedMatches.foreach {
          case ((first, second), count) =>

            println(
              s"${playerNames(first)} et " +
                s"${playerNames(second)} ont joue $count fois."
            )

        }

      }

      validate("Q9",

        repeatedMatches.toMap == Map(
          (1L, 3L) -> 2
        )

      )

      // ==========================================
      // PLAYER STATISTICS
      // ==========================================

      // Out-degree = number of victories
      // In-degree = number of defeats

      val playerStats = graph.vertices

        .leftOuterJoin(graph.outDegrees)

        .leftOuterJoin(graph.inDegrees)

        .map {

          case (id, ((player, wins), losses)) =>

            (
              id,
              player,
              wins.getOrElse(0),
              losses.getOrElse(0)
            )

        }

        .cache()

      // ==========================================
      // Q10. WINNERS AND LOSERS
      // ==========================================

      section("Q10 - ANALYSE DES VICTOIRES ET DEFAITES")

      val winners = playerStats

        .filter {
          case (_, _, wins, _) => wins > 0
        }

        .collect()
        .sortBy {
          case (_, player, wins, _) =>
            (-wins, player.name)
        }

      val losers = playerStats

        .filter {
          case (_, _, _, losses) => losses > 0
        }

        .collect()
        .sortBy {
          case (_, player, _, losses) =>
            (-losses, player.name)
        }

      val winnersAndLosers = playerStats

        .filter {
          case (_, _, wins, losses) =>
            wins > 0 && losses > 0
        }

        .collect()
        .sortBy {
          case (_, player, wins, _) =>
            (-wins, player.name)
        }

      println("\n--- JOUEURS AYANT AU MOINS UNE VICTOIRE ---")

      winners.foreach {
        case (_, player, wins, _) =>
          println(s"${player.name} : $wins victoire(s)")
      }

      println("\n--- JOUEURS AYANT AU MOINS UNE DEFAITE ---")

      losers.foreach {
        case (_, player, _, losses) =>
          println(s"${player.name} : $losses defaite(s)")
      }

      println("\n--- JOUEURS AYANT GAGNE ET PERDU ---")

      winnersAndLosers.foreach {
        case (_, player, wins, losses) =>

          println(
            s"${player.name} : " +
              s"$wins victoire(s), $losses defaite(s)"
          )

      }

      println(s"\nNombre de gagnants : ${winners.length}")
      println(s"Nombre de perdants : ${losers.length}")
      println(s"Gagnants et perdants : ${winnersAndLosers.length}")

      val allStats = playerStats.collect()

      val actualStats = allStats.map {
        case (_, player, wins, losses) =>
          (player.name, (wins, losses))
      }.toMap

      val expectedStats = Map(
        "Novak Djokovic" -> (4, 1),
        "Roger Federer" -> (4, 1),
        "Rafael Nadal" -> (3, 1),
        "Stan Wawrinka" -> (2, 2),
        "Andy Murray" -> (1, 2),
        "Kei Nishikori" -> (1, 2),
        "Tomas Berdych" -> (0, 3),
        "David Ferrer" -> (0, 3)
      )

      validate("Q10",

        winners.length == 6 &&
          losers.length == 8 &&
          winnersAndLosers.length == 6 &&
          allStats.map(_._3).sum == 15 &&
          allStats.map(_._4).sum == 15 &&
          actualStats == expectedStats

      )

      // ==========================================
      // Q11. JOUEURS SANS VICTOIRE
      // ==========================================

      section("Q11 - JOUEURS SANS VICTOIRE")

      val noWins = playerStats

        .filter {
          case (_, _, wins, _) => wins == 0
        }

        .collect()
        .sortBy(_._2.name)

      noWins.foreach {
        case (_, player, _, losses) =>

          println(
            s"${player.name} (${player.country}) : " +
              s"0 victoire, $losses defaite(s)"
          )

      }

      println(s"\nNombre de joueurs sans victoire : ${noWins.length}")

      validate("Q11",

        noWins.map(_._2.name).toSet == Set(
          "David Ferrer",
          "Tomas Berdych"
        )

      )

      // ==========================================
      // Q12. JOUEURS SANS DEFAITE
      // ==========================================

      section("Q12 - JOUEURS SANS DEFAITE")

      val noLosses = playerStats

        .filter {
          case (_, _, _, losses) => losses == 0
        }

        .collect()

      if (noLosses.isEmpty) {

        println("Aucun joueur invaincu dans ce tournoi.")

      } else {

        noLosses.foreach {
          case (_, player, wins, _) =>

            println(
              s"${player.name} : " +
                s"$wins victoire(s), 0 defaite"
            )

        }

      }

      println(s"\nNombre de joueurs invaincus : ${noLosses.length}")

      validate("Q12", noLosses.isEmpty)

      // ==========================================
      // Q13. PAGERANK
      // ==========================================

      section("Q13 - PAGERANK ET CLASSEMENT PAR VICTOIRES")

      // Original graph: winner -> loser
      // Reversed graph: loser -> winner

      val reversedGraph = graph.reverse

      // PageRank configuration
      val tolerance = 0.0001
      val resetProbability = 0.15

      val pageRankGraph = reversedGraph.pageRank(
        tolerance,
        resetProbability
      )

      val pageRankRanking = pageRankGraph.vertices

        .join(graph.vertices)

        .map {
          case (id, (score, player)) =>
            (id, player, score)
        }

        .sortBy {
          case (_, player, score) =>
            (-score, player.name)
        }

        .collect()

      println(s"Tolerance : $tolerance")
      println(s"Reset probability : $resetProbability")

      println("\n--- CLASSEMENT PAGERANK COMPLET ---")

      pageRankRanking.zipWithIndex.foreach {
        case ((_, player, score), index) =>

          println(
            f"${index + 1}%d. ${player.name}%s : $score%.6f"
          )

      }

      val top3PageRank = pageRankRanking.take(3)

      println("\n--- TOP 3 PAGERANK ---")

      top3PageRank.zipWithIndex.foreach {
        case ((_, player, score), index) =>

          println(
            f"${index + 1}%d. ${player.name}%s " +
              f"(${player.country}%s) : $score%.6f"
          )

      }

      // Ranking based on number of victories

      val winsRanking = playerStats

        .sortBy {
          case (_, player, wins, _) =>
            (-wins, player.name)
        }

        .collect()

      val top3Wins = winsRanking.take(3)

      println("\n--- CLASSEMENT COMPLET PAR VICTOIRES ---")

      winsRanking.zipWithIndex.foreach {
        case ((_, player, wins, losses), index) =>

          println(
            s"${index + 1}. ${player.name} : " +
              s"$wins victoire(s), $losses defaite(s)"
          )

      }

      println("\n--- TOP 3 PAR VICTOIRES ---")

      top3Wins.zipWithIndex.foreach {
        case ((_, player, wins, _), index) =>

          println(
            s"${index + 1}. ${player.name} : $wins victoire(s)"
          )

      }

      // ==========================================
      // PAGERANK VS VICTORIES
      // ==========================================

      println("\n--- COMPARAISON DES DEUX CLASSEMENTS ---")

      println(
        f"${"Rang"}%-6s " +
          f"${"PageRank"}%-25s " +
          f"${"Victoires"}%-25s"
      )

      println("-" * 65)

      top3PageRank.zip(top3Wins).zipWithIndex.foreach {

        case (((_, prPlayer, _), (_, winPlayer, _, _)), index) =>

          println(
            f"${index + 1}%-6d " +
              f"${prPlayer.name}%-25s " +
              f"${winPlayer.name}%-25s"
          )

      }

      val pageRankIds = top3PageRank.map(_._1).toSet
      val winsIds = top3Wins.map(_._1).toSet

      val commonPlayers =
        pageRankIds.intersect(winsIds)

      println(
        s"\nJoueurs communs aux deux TOP 3 : " +
          s"${commonPlayers.size}/3"
      )

      commonPlayers.toSeq.sorted.foreach { id =>
        println(s"- ${playerNames(id)}")
      }

      val sameOrder = top3PageRank.map(_._1).toList ==
        top3Wins.map(_._1).toList

      println("\n--- INTERPRETATION ---")

      if (pageRankIds == winsIds) {

        println("Les deux methodes identifient les memes joueurs.")

      } else {

        println("Les deux methodes identifient des joueurs differents.")

      }

      if (sameOrder) {

        println("L'ordre des joueurs est identique.")

      } else {

        println("L'ordre des joueurs est different.")

      }

      println(
        "Le classement par victoires compte les matchs gagnes."
      )

      println(
        "PageRank tient compte de la structure du graphe " +
          "et de l'importance des adversaires."
      )

      println(
        "Le PageRank utilise ici les relations non ponderees, " +
          "et non les points du tournoi."
      )

      val validScores = pageRankRanking.forall {
        case (_, _, score) =>

          !java.lang.Double.isNaN(score) &&
            !java.lang.Double.isInfinite(score) &&
            score >= 0.0

      }

      validate("Q13",

        pageRankRanking.length == 8 &&
          top3PageRank.length == 3 &&
          top3Wins.length == 3 &&
          validScores &&
          winsIds == Set(1L, 3L, 17L) &&
          reversedGraph.numEdges == graph.numEdges

      )

      // ==========================================
      // FINAL STATISTICS
      // ==========================================

      section("SYNTHESE GENERALE DU TOURNOI")

      val statsWithPoints = totalPointsByPlayer

        .map {
          case (id, _, points) => (id, points)
        }

        .join(

          playerStats.map {
            case (id, player, wins, losses) =>
              (id, (player, wins, losses))
          }

        )

        .map {

          case (_, (points, (player, wins, losses))) =>

            val played = wins + losses

            val winRate =

              if (played > 0)
                wins.toDouble / played * 100.0
              else
                0.0

            (
              player.name,
              player.country,
              played,
              wins,
              losses,
              points,
              winRate
            )

        }

        .sortBy {
          case (name, _, _, _, _, points, _) =>
            (-points, name)
        }

        .collect()

      println(
        f"${"Joueur"}%-22s " +
          f"${"Pays"}%-5s " +
          f"${"MJ"}%4s " +
          f"${"V"}%4s " +
          f"${"D"}%4s " +
          f"${"Pts"}%5s " +
          f"${"WinRate"}%10s"
      )

      println("-" * 65)

      statsWithPoints.foreach {

        case (name, country, played, wins, losses, points, rate) =>

          println(
            f"$name%-22s " +
              f"$country%-5s " +
              f"$played%4d " +
              f"$wins%4d " +
              f"$losses%4d " +
              f"$points%5d " +
              f"$rate%9.2f%%"
          )

      }

      // ==========================================
      // GLOBAL VALIDATION
      // ==========================================

      section("FINAL GLOBAL VALIDATION")

      println(s"Players          : $numberOfPlayers / 8")
      println(s"Matches          : $numberOfMatches / 15")
      println(s"Points           : $totalPoints / 33")
      println(s"Questions passed : $passedTests / 13")

      val successRate = passedTests.toDouble / 13 * 100

      println(f"Success rate     : $successRate%.2f%%")

      require(passedTests == 13)

      println("\nALL GRAPHX QUESTIONS: SUCCESS")
      println("ATP FINALS 2015 ANALYSIS COMPLETED")

      // Release cached data

      totalPointsByPlayer.unpersist()
      playerStats.unpersist()
      pageRankGraph.unpersist()
      graph.unpersist()

    } finally {

      spark.stop()

    }

  }

}
