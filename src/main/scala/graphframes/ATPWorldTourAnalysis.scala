package graphframes

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame
import org.apache.spark.sql.expressions.Window

object ATPWorldTourAnalysis {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ATP World Tour Analytics")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "8")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    // ==========================================
    // QUESTION 1: Data Loading and Preparation
    // ==========================================

    val playersRaw = spark.read
      .option("header", "true")
      .csv("data/player_overviews.csv")

    val matchesRaw = spark.read
      .option("header", "true")
      .csv("data/match_scores_2020-2022.csv")

    val tournamentsRaw = spark.read
      .option("header", "true")
      .csv("data/tournaments_2020-2022.csv")

    println("\n========== RAW DATASETS ==========")

    println(s"Players: ${playersRaw.count()}")
    println(s"Matches: ${matchesRaw.count()}")
    println(s"Tournaments: ${tournamentsRaw.count()}")

    // Players DataFrame

    val players = playersRaw.select(
      col("player_id").as("id"),
      col("first_name"),
      col("last_name"),
      concat_ws(" ",
        col("first_name"),
        col("last_name")
      ).as("name"),
      col("flag_code").as("country"),
      to_date(
        col("birthdate"),
        "yyyy.MM.dd"
      ).as("birthdate"),
      col("height_cm").cast("int"),
      col("weight_kg").cast("int"),
      col("handedness"),
      col("backhand")
    ).dropDuplicates()

    // Matches DataFrame

    val matches = matchesRaw.select(
      col("match_id"),
      col("winner_id").as("src"),
      col("loser_id").as("dst"),
      col("tourn_id"),
      col("tourn_name"),
      col("tourn_start_year").cast("int"),
      to_date(
        col("tourn_start_date"),
        "yyyy.MM.dd"
      ).as("tourn_start_date"),
      col("tourn_round"),
      col("tourn_round_order").cast("int"),
      col("match_score"),
      col("winner_sets").cast("int"),
      col("loser_sets").cast("int"),
      col("winner_games").cast("int"),
      col("loser_games").cast("int")
    )

    // Tournaments DataFrame

    val tournaments = tournamentsRaw.select(
      col("tourn_id"),
      col("tourn_name"),
      col("tourn_type"),
      col("tourn_start_year").cast("int"),
      col("tourn_ground"),
      col("tourn_location")
    )

    // Display schemas and samples

    println("\n========== PLAYERS ==========")

    players.printSchema()
    players.show(10, false)

    println("\n========== MATCHES ==========")

    matches.printSchema()
    matches.show(10, false)

    println("\n========== TOURNAMENTS ==========")

    tournaments.printSchema()
    tournaments.show(10, false)

    // Data quality analysis

    val matchPlayerIds = matches
      .select(col("src").as("id"))
      .union(matches.select(col("dst").as("id")))
      .distinct()

    val missingPlayers = matchPlayerIds.join(
      players.select("id"),
      Seq("id"),
      "left_anti"
    )

    println("\n========== DATA QUALITY ==========")

    println(s"Cleaned players: ${players.count()}")
    println(s"Total matches: ${matches.count()}")
    println(s"Unique match players: ${matchPlayerIds.count()}")
    println(s"Missing player profiles: ${missingPlayers.count()}")

    println(s"Missing birthdates: ${
      players.filter(col("birthdate").isNull).count()
    }")

    println("\n========== END OF QUESTION 1 ==========")

    // ==========================================
    // QUESTION 2: Graph Construction
    // ==========================================

    println("\n========== QUESTION 2 ==========")

    // Complete the vertices with missing player IDs

    val vertices = players
      .withColumn("profile_available", lit(true))
      .unionByName(
        missingPlayers
          .withColumn("profile_available", lit(false)),
        allowMissingColumns = true
      )
      .cache()

    // Each match represents a directed edge

    val edges = matches.cache()

    // Validate graph identifiers

    require(
      vertices.filter(col("id").isNull).count() == 0,
      "Null vertex identifiers detected"
    )

    require(
      vertices.count() == vertices.select("id").distinct().count(),
      "Duplicate vertex identifiers detected"
    )

    require(
      edges.filter(
        col("src").isNull || col("dst").isNull
      ).count() == 0,
      "Invalid edge identifiers detected"
    )

    val unmatchedIds = matchPlayerIds.join(
      vertices.select("id"),
      Seq("id"),
      "left_anti"
    ).count()

    require(
      unmatchedIds == 0,
      "Some edges reference missing vertices"
    )

    // Create the GraphFrame

    val graph = GraphFrame(vertices, edges)

    println("\n========== GRAPH STATISTICS ==========")

    println(s"Total vertices: ${graph.vertices.count()}")
    println(s"Total edges: ${graph.edges.count()}")
    println(s"Active players: ${matchPlayerIds.count()}")

    println(s"Vertices with profile: ${
      graph.vertices
        .filter(col("profile_available") === true)
        .count()
    }")

    println(s"Vertices without profile: ${
      graph.vertices
        .filter(col("profile_available") === false)
        .count()
    }")

    println(s"Unmatched edge identifiers: $unmatchedIds")

    println("\n========== SAMPLE VERTICES ==========")

    graph.vertices.show(5, false)

    println("\n========== SAMPLE EDGES ==========")

    graph.edges.show(5, false)

    println("\n========== SAMPLE TRIPLETS ==========")

    graph.triplets.select(
      col("src.id").as("winner_id"),
      col("src.name").as("winner"),
      col("dst.id").as("loser_id"),
      col("dst.name").as("loser"),
      col("edge.tourn_name").as("tournament"),
      col("edge.match_score").as("score")
    ).show(10, false)

    println("\n========== END OF QUESTION 2 ==========")

    // ==========================================
    // QUESTION 3: Tournament Analysis
    // ==========================================

    println("\n========== QUESTION 3 ==========")

    def showTournamentResults(
                               tournamentName: String,
                               year: Int
                             ): Unit = {

      val tournamentGraph = graph.filterEdges(
        lower(col("tourn_name")) ===
          tournamentName.trim.toLowerCase &&
          col("tourn_start_year") === year
      ).dropIsolatedVertices()

      val tournamentResults = tournamentGraph.triplets
        .select(
          col("edge.tourn_start_year").as("year"),
          col("edge.tourn_round").as("round"),
          col("edge.tourn_round_order").as("round_order"),

          coalesce(
            col("src.name"),
            col("src.id")
          ).as("Winner"),

          coalesce(
            col("dst.name"),
            col("dst.id")
          ).as("Loser"),

          col("edge.match_score").as("match_score")
        )
        .orderBy(desc("round_order"))

      println(s"\nTournament: $tournamentName")
      println(s"Year: $year")
      println(s"Total matches: ${tournamentResults.count()}")

      tournamentResults.show(200, false)
    }

    // Test the function

    showTournamentResults("nitto-atp-finals", 2020)

    println("\n========== END OF QUESTION 3 ==========")

    // ==========================================
    // QUESTION 4: ATP Finals 2020 Subgraph
    // ==========================================

    println("\n========== QUESTION 4 ==========")

    val finalsGraph = graph.filterEdges(
      col("tourn_name") === "nitto-atp-finals" &&
        col("tourn_start_year") === 2020
    ).dropIsolatedVertices()

    println("\n========== ATP FINALS 2020 ==========")

    println(s"Total players: ${finalsGraph.vertices.count()}")
    println(s"Total matches: ${finalsGraph.edges.count()}")

    println("\n========== PARTICIPATING PLAYERS ==========")

    finalsGraph.vertices
      .select("id", "name", "country")
      .orderBy("name")
      .show(false)

    println("\n========== MATCH DISTRIBUTION ==========")

    finalsGraph.edges
      .groupBy("tourn_round", "tourn_round_order")
      .agg(count("*").as("total_matches"))
      .orderBy(desc("tourn_round_order"))
      .show(false)

    println("\n========== END OF QUESTION 4 ==========")

    // ==========================================
    // QUESTION 5: Automatic Group Detection
    // ==========================================

    println("\n========== QUESTION 5 ==========")

    // Keep only group-stage matches

    val groupStageGraph = finalsGraph
      .filterEdges(col("tourn_round") === "Round Robin")
      .dropIsolatedVertices()

    // Configure Spark checkpoint directory

    spark.sparkContext.setCheckpointDir(
      "checkpoint/graphframes"
    )

    // Detect connected components

    val groups = groupStageGraph
      .connectedComponents
      .run()
      .cache()

    println("\n========== DETECTED GROUPS ==========")

    groups
      .select("component", "id", "name", "country")
      .orderBy("component", "name")
      .show(false)

    // Summarize each group

    val groupSummary = groups
      .groupBy("component")
      .agg(
        count("*").as("total_players"),
        sort_array(
          collect_list("name")
        ).as("players")
      )

    println("\n========== GROUP SUMMARY ==========")

    groupSummary.show(false)

    println(s"Number of groups: ${groupSummary.count()}")
    println(s"Group-stage matches: ${groupStageGraph.edges.count()}")

    // Validate group structure

    require(groupSummary.count() == 2,
      "Expected exactly two groups")

    require(
      groupSummary
        .filter(col("total_players") =!= 4)
        .count() == 0,
      "Each group must contain four players"
    )

    println("Group detection: SUCCESS")

    println("\n========== END OF QUESTION 5 ==========")

    // ==========================================
    // QUESTION 6: Qualified Players
    // ==========================================

    println("\n========== QUESTION 6 ==========")

    val wins = groupStageGraph.outDegrees
      .withColumnRenamed("outDegree", "wins")

    val losses = groupStageGraph.inDegrees
      .withColumnRenamed("inDegree", "losses")

    val groupRanking = groups
      .select("component", "id", "name")
      .join(wins, Seq("id"), "left")
      .join(losses, Seq("id"), "left")
      .na.fill(0, Seq("wins", "losses"))
      .withColumn(
        "played",
        col("wins") + col("losses")
      )

    val rankingWindow = Window
      .partitionBy("component")
      .orderBy(desc("wins"), asc("id"))

    val rankedPlayers = groupRanking
      .withColumn(
        "rank",
        row_number().over(rankingWindow)
      )
      .withColumn(
        "status",
        when(col("rank") <= 2, "Qualified")
          .otherwise("Eliminated")
      )
      .cache()

    println("\n========== GROUP STANDINGS ==========")

    rankedPlayers
      .select(
        "component",
        "rank",
        "name",
        "played",
        "wins",
        "losses",
        "status"
      )
      .orderBy("component", "rank")
      .show(false)

    println("\n========== QUALIFIED PLAYERS ==========")

    val qualifiedPlayers = rankedPlayers
      .filter(col("rank") <= 2)

    qualifiedPlayers
      .select("component", "name", "wins", "rank")
      .orderBy("component", "rank")
      .show(false)

    println(s"Total qualified players: ${
      qualifiedPlayers.count()
    }")

    require(
      qualifiedPlayers.count() == 4,
      "Expected four qualified players"
    )

    println("\n========== END OF QUESTION 6 ==========")

    // ==========================================
    // QUESTION 7: Major Tournaments Subgraph
    // ==========================================

    println("\n========== QUESTION 7 ==========")

    println("\n========== TOURNAMENT CATEGORIES ==========")

    tournaments
      .groupBy("tourn_type")
      .count()
      .orderBy(desc("count"))
      .show(false)

    // Select major tournaments

    val majorTournaments = tournaments
      .filter(
        col("tourn_type").isin(
          "Grand Slam",
          "Masters 1000",
          "ATP 500"
        )
      )
      .select(
        "tourn_id",
        "tourn_start_year",
        "tourn_type"
      )
      .distinct()

    // Join matches with tournament categories

    val majorEdges = graph.edges
      .join(
        majorTournaments,
        Seq("tourn_id", "tourn_start_year"),
        "inner"
      )
      .cache()

    // Construct the major tournaments graph

    val majorGraph = GraphFrame(
      graph.vertices,
      majorEdges
    ).dropIsolatedVertices()

    println("\n========== MAJOR GRAPH STATISTICS ==========")

    println(s"Total players: ${majorGraph.vertices.count()}")
    println(s"Total matches: ${majorGraph.edges.count()}")
    println(s"Total tournaments: ${majorTournaments.count()}")

    println("\n========== MATCHES BY CATEGORY ==========")

    majorGraph.edges
      .groupBy("tourn_type")
      .agg(
        count("*").as("total_matches")
      )
      .orderBy(desc("total_matches"))
      .show(false)

    println("\n========== MATCHES BY YEAR AND CATEGORY ==========")

    majorGraph.edges
      .groupBy("tourn_start_year", "tourn_type")
      .agg(
        count("*").as("total_matches")
      )
      .orderBy("tourn_start_year", "tourn_type")
      .show(false)

    // Validate graph consistency

    require(
      majorGraph.edges.count() > 0,
      "Major tournaments graph is empty"
    )

    require(
      majorGraph.edges.count() <= graph.edges.count(),
      "Unexpected match duplication"
    )

    println("\n========== END OF QUESTION 7 ==========")

    // ==========================================
    // QUESTION 8: Top 10 Player Rankings
    // ==========================================

    println("\n========== QUESTION 8 ==========")

    // Filter major tournaments for 2020

    val majorGraph2020 = majorGraph
      .filterEdges(col("tourn_start_year") === 2020)
      .dropIsolatedVertices()

    println("\n========== MAJOR TOURNAMENTS 2020 ==========")

    println(s"Total players: ${majorGraph2020.vertices.count()}")
    println(s"Total matches: ${majorGraph2020.edges.count()}")

    // ------------------------------------------
    // Method 1: Ranking by number of victories
    // ------------------------------------------

    val topWins = majorGraph2020.outDegrees
      .withColumnRenamed("outDegree", "wins")
      .join(
        majorGraph2020.vertices.select("id", "name"),
        Seq("id"),
        "inner"
      )
      .select(
        col("id"),
        coalesce(col("name"), col("id")).as("player"),
        col("wins")
      )
      .orderBy(desc("wins"), asc("id"))
      .limit(10)
      .cache()

    println("\n========== TOP 10 - VICTORIES ==========")

    topWins.show(false)

    // ------------------------------------------
    // Method 2: Ranking by PageRank
    // ------------------------------------------

    // Reverse the direction of the edges

    val reversedEdges = majorGraph2020.edges
      .select(
        col("dst").as("src"),
        col("src").as("dst")
      )

    val reversedGraph = GraphFrame(
      majorGraph2020.vertices,
      reversedEdges
    )

    // Execute PageRank

    val pageRankResults = reversedGraph.pageRank
      .resetProbability(0.15)
      .maxIter(20)
      .run()

    val topPageRank = pageRankResults.vertices
      .select(
        col("id"),
        coalesce(col("name"), col("id")).as("player"),
        col("pagerank")
      )
      .orderBy(desc("pagerank"), asc("id"))
      .limit(10)
      .cache()

    println("\n========== TOP 10 - PAGERANK ==========")

    topPageRank.show(false)

    // ------------------------------------------
    // Compare the two ranking methods
    // ------------------------------------------

    val commonPlayers = topWins
      .select("id", "player", "wins")
      .join(
        topPageRank.select("id", "pagerank"),
        Seq("id"),
        "inner"
      )
      .orderBy(desc("pagerank"))

    println("\n========== RANKING COMPARISON ==========")

    commonPlayers.show(false)

    println(s"Common players in both rankings: ${
      commonPlayers.count()
    } / 10")

    println("\n========== END OF QUESTION 8 ==========")

    println("\n========== ALL QUESTIONS COMPLETED ==========")

    spark.stop()
  }
}