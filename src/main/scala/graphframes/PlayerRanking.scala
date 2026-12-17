package graphframes

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object PlayerRanking {

  def majorTournaments(tournaments: DataFrame): DataFrame = {

    tournaments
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
  }

  def majorGraph(
                  graph: GraphFrame,
                  tournaments: DataFrame
                ): GraphFrame = {

    val majorEdges = graph.edges
      .join(
        tournaments,
        Seq("tourn_id", "tourn_start_year"),
        "inner"
      )
      .cache()

    require(
      majorEdges.limit(1).count() > 0,
      "Major tournaments graph is empty"
    )

    require(
      majorEdges
        .groupBy("match_id")
        .count()
        .filter(col("count") > 1)
        .limit(1)
        .count() == 0,
      "Unexpected match duplication"
    )

    GraphFrame(
      graph.vertices,
      majorEdges
    ).dropIsolatedVertices()
  }

  def matchesByCategory(graph: GraphFrame): DataFrame = {

    graph.edges
      .groupBy("tourn_type")
      .agg(count("*").as("total_matches"))
      .orderBy(desc("total_matches"))
  }

  def matchesByYear(graph: GraphFrame): DataFrame = {

    graph.edges
      .groupBy("tourn_start_year", "tourn_type")
      .agg(count("*").as("total_matches"))
      .orderBy("tourn_start_year", "tourn_type")
  }

  def showMajorGraph(
                      graph: GraphFrame,
                      tournaments: DataFrame
                    ): Unit = {

    println("\n========== MAJOR GRAPH STATISTICS ==========")

    println(s"Total players: ${graph.vertices.count()}")
    println(s"Total matches: ${graph.edges.count()}")
    println(s"Total tournaments: ${tournaments.count()}")

    println("\n========== MATCHES BY CATEGORY ==========")

    matchesByCategory(graph).show(false)

    println("\n========== MATCHES BY YEAR AND CATEGORY ==========")

    matchesByYear(graph).show(false)
  }

  def forYear(
               graph: GraphFrame,
               year: Int
             ): GraphFrame = {

    graph
      .filterEdges(col("tourn_start_year") === year)
      .dropIsolatedVertices()
  }

  def byVictories(
                   graph: GraphFrame,
                   limit: Int = 10
                 ): DataFrame = {

    graph.outDegrees
      .withColumnRenamed("outDegree", "wins")
      .join(
        graph.vertices.select("id", "name"),
        Seq("id"),
        "inner"
      )
      .select(
        col("id"),
        coalesce(col("name"), col("id")).as("player"),
        col("wins")
      )
      .orderBy(desc("wins"), asc("id"))
      .limit(limit)
      .cache()
  }

  def byPageRank(
                  graph: GraphFrame,
                  limit: Int = 10
                ): DataFrame = {

    val reversedEdges = graph.edges.select(
      col("dst").as("src"),
      col("src").as("dst")
    )

    val reversedGraph = GraphFrame(
      graph.vertices,
      reversedEdges
    )

    val result = reversedGraph.pageRank
      .resetProbability(0.15)
      .maxIter(20)
      .run()

    result.vertices
      .select(
        col("id"),
        coalesce(col("name"), col("id")).as("player"),
        col("pagerank")
      )
      .orderBy(desc("pagerank"), asc("id"))
      .limit(limit)
      .cache()
  }

  def compare(
               wins: DataFrame,
               pageRank: DataFrame
             ): DataFrame = {

    wins
      .select("id", "player", "wins")
      .join(
        pageRank.select("id", "pagerank"),
        Seq("id"),
        "inner"
      )
      .orderBy(desc("pagerank"))
  }
}