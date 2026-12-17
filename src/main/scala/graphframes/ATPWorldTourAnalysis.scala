package graphframes

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._

object ATPWorldTourAnalysis {

  def main(args: Array[String]): Unit = {

    // Execution configuration

    val exportEnabled = args.contains("--export")

    val selection = args.filterNot(_ == "--export")

    require(
      selection.length <= 1,
      "Usage: all or 1,2,...,8 [--export]"
    )

    val selectedQuestions =
      if (selection.isEmpty || selection.head == "all") {
        (1 to 8).toSet
      } else {
        selection.head.split(",")
          .map(_.trim.toInt)
          .toSet
      }

    require(
      selectedQuestions.nonEmpty &&
        selectedQuestions.forall(q => q >= 1 && q <= 8),
      "Questions must be between 1 and 8"
    )

    val applicationStart = System.nanoTime()

    val spark = SparkConfig.createSession()

    println("\n========== EXECUTION CONFIGURATION ==========")

    println(
      s"Selected questions: ${
        selectedQuestions.toSeq.sorted.mkString(", ")
      }"
    )

    println(s"CSV export enabled: $exportEnabled")

    try {

      // ==========================================
      // LAZY INITIALIZATION
      // ==========================================

      lazy val players =
        DataLoader.loadPlayers(spark).cache()

      lazy val matches =
        DataLoader.loadMatches(spark).cache()

      lazy val tournaments =
        DataLoader.loadTournaments(spark).cache()

      lazy val matchPlayerIds =
        DataLoader.getMatchPlayerIds(matches).cache()

      lazy val missingPlayers =
        DataLoader.findMissingPlayers(
          players,
          matchPlayerIds
        ).cache()

      lazy val graph = GraphBuilder.build(
        players,
        matches,
        missingPlayers,
        matchPlayerIds
      )

      lazy val finalsGraph =
        TournamentAnalytics.subgraph(
          graph,
          "nitto-atp-finals",
          2020
        )

      lazy val groupStageGraph =
        GroupAnalytics.groupStage(finalsGraph)

      lazy val groups =
        GroupAnalytics.detectGroups(groupStageGraph)

      lazy val standings =
        GroupAnalytics.standings(
          groupStageGraph,
          groups
        )

      lazy val majorTournaments =
        PlayerRanking.majorTournaments(tournaments).cache()

      lazy val majorGraph =
        PlayerRanking.majorGraph(graph, majorTournaments)

      lazy val majorGraph2020 =
        PlayerRanking.forYear(majorGraph, 2020)

      // Conditional CSV export

      def export(name: String, data: => DataFrame): Unit = {

        if (exportEnabled) {
          ResultExporter.csv(data, name)
        }
      }

      // Execute and measure a selected question

      def runQuestion(number: Int)(body: => Unit): Unit = {

        if (selectedQuestions.contains(number)) {

          println(s"\n========== QUESTION $number ==========")

          val start = System.nanoTime()

          body

          val elapsed =
            (System.nanoTime() - start) / 1e9

          println(f"Execution time: $elapsed%.2f seconds")

          println(
            s"========== END OF QUESTION $number =========="
          )
        }
      }

      // ==========================================
      // QUESTION 1
      // ==========================================

      runQuestion(1) {

        println("\n========== PLAYERS SCHEMA ==========")

        players.printSchema()

        println("\n========== MATCHES SCHEMA ==========")

        matches.printSchema()

        println("\n========== DATA QUALITY ==========")

        println(s"Cleaned players: ${players.count()}")
        println(s"Total matches: ${matches.count()}")
        println(s"Total tournaments: ${tournaments.count()}")
        println(s"Unique match players: ${matchPlayerIds.count()}")
        println(s"Missing player profiles: ${missingPlayers.count()}")

        println(s"Missing birthdates: ${
          players.filter(col("birthdate").isNull).count()
        }")

        export("missing_players", missingPlayers)
      }

      // ==========================================
      // QUESTION 2
      // ==========================================

      runQuestion(2) {

        GraphBuilder.showStatistics(
          graph,
          matchPlayerIds
        )

        println("\n========== SAMPLE TRIPLETS ==========")

        graph.triplets.select(
          col("src.id").as("winner_id"),
          col("src.name").as("winner"),
          col("dst.id").as("loser_id"),
          col("dst.name").as("loser"),
          col("edge.tourn_name").as("tournament"),
          col("edge.match_score").as("score")
        ).show(10, false)
      }

      // ==========================================
      // QUESTION 3
      // ==========================================

      runQuestion(3) {

        val results =
          TournamentAnalytics.showTournamentResults(
            graph,
            "nitto-atp-finals",
            2020
          )

        export("tournament_results", results)
      }

      // ==========================================
      // QUESTION 4
      // ==========================================

      runQuestion(4) {

        TournamentAnalytics.showFinals(finalsGraph)

        export(
          "finals_participants",
          TournamentAnalytics.participants(finalsGraph)
        )

        export(
          "finals_match_distribution",
          TournamentAnalytics.matchDistribution(finalsGraph)
        )
      }

      // ==========================================
      // QUESTION 5
      // ==========================================

      runQuestion(5) {

        GroupAnalytics.showGroups(
          groupStageGraph,
          groups
        )

        export(
          "detected_groups",
          GroupAnalytics.summary(groups)
        )
      }

      // ==========================================
      // QUESTION 6
      // ==========================================

      runQuestion(6) {

        GroupAnalytics.showStandings(standings)

        export(
          "group_standings",
          standings.orderBy("component", "rank")
        )

        export(
          "qualified_players",
          GroupAnalytics.qualifiedPlayers(standings)
        )
      }

      // ==========================================
      // QUESTION 7
      // ==========================================

      runQuestion(7) {

        PlayerRanking.showMajorGraph(
          majorGraph,
          majorTournaments
        )

        export(
          "major_matches_by_category",
          PlayerRanking.matchesByCategory(majorGraph)
        )

        export(
          "major_matches_by_year",
          PlayerRanking.matchesByYear(majorGraph)
        )
      }

      // ==========================================
      // QUESTION 8
      // ==========================================

      runQuestion(8) {

        println("\n========== MAJOR TOURNAMENTS 2020 ==========")

        println(s"Total players: ${majorGraph2020.vertices.count()}")
        println(s"Total matches: ${majorGraph2020.edges.count()}")

        val topWins =
          PlayerRanking.byVictories(majorGraph2020)

        val topPageRank =
          PlayerRanking.byPageRank(majorGraph2020)

        println("\n========== TOP 10 - VICTORIES ==========")

        topWins.show(false)

        println("\n========== TOP 10 - PAGERANK ==========")

        topPageRank.show(false)

        val comparison = PlayerRanking.compare(
          topWins,
          topPageRank
        )

        println("\n========== RANKING COMPARISON ==========")

        comparison.show(false)

        println(s"Common players: ${comparison.count()} / 10")

        export("top10_victories", topWins)

        export("top10_pagerank", topPageRank)

        export("ranking_comparison", comparison)
      }

      // ==========================================
      // EXECUTION SUMMARY
      // ==========================================

      val totalTime =
        (System.nanoTime() - applicationStart) / 1e9

      println("\n========== EXECUTION SUMMARY ==========")

      println(f"Total execution time: $totalTime%.2f seconds")

      println("========== SELECTED QUESTIONS COMPLETED ==========")

    } finally {

      spark.stop()
    }
  }
}