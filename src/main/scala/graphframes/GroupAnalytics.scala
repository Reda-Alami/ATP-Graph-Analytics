package graphframes

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.expressions.Window
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object GroupAnalytics {

  def groupStage(finalsGraph: GraphFrame): GraphFrame = {

    finalsGraph
      .filterEdges(col("tourn_round") === "Round Robin")
      .dropIsolatedVertices()
  }

  def detectGroups(graph: GraphFrame): DataFrame = {

    val groups = graph
      .connectedComponents
      .run()
      .cache()

    val sizes = groups
      .groupBy("component")
      .count()
      .collect()

    require(
      sizes.length == 2 &&
        sizes.forall(_.getLong(1) == 4L),
      "Expected two groups of four players"
    )

    groups
  }

  def summary(groups: DataFrame): DataFrame = {

    groups
      .groupBy("component")
      .agg(
        count("*").as("total_players"),
        sort_array(
          collect_list(coalesce(col("name"), col("id")))
        ).as("players")
      )
      .orderBy("component")
  }

  def showGroups(
                  graph: GraphFrame,
                  groups: DataFrame
                ): Unit = {

    println("\n========== DETECTED GROUPS ==========")

    groups
      .select("component", "id", "name", "country")
      .orderBy("component", "name")
      .show(false)

    println("\n========== GROUP SUMMARY ==========")

    summary(groups).show(false)

    println("Number of groups: 2")
    println(s"Group-stage matches: ${graph.edges.count()}")

    println("Group detection: SUCCESS")
  }

  def standings(
                 graph: GraphFrame,
                 groups: DataFrame
               ): DataFrame = {

    val wins = graph.outDegrees
      .withColumnRenamed("outDegree", "wins")

    val losses = graph.inDegrees
      .withColumnRenamed("inDegree", "losses")

    val rankingWindow = Window
      .partitionBy("component")
      .orderBy(desc("wins"), asc("id"))

    groups
      .select("component", "id", "name")
      .join(wins, Seq("id"), "left")
      .join(losses, Seq("id"), "left")
      .na.fill(0, Seq("wins", "losses"))
      .withColumn(
        "played",
        col("wins") + col("losses")
      )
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
  }

  def qualifiedPlayers(standings: DataFrame): DataFrame = {

    standings
      .filter(col("rank") <= 2)
      .select("component", "id", "name", "wins", "rank")
      .orderBy("component", "rank")
  }

  def showStandings(standings: DataFrame): Unit = {

    println("\n========== GROUP STANDINGS ==========")

    standings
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

    val qualified = qualifiedPlayers(standings)

    qualified.show(false)

    val total = qualified.count()

    require(total == 4, "Expected four qualified players")

    println(s"Total qualified players: $total")
  }
}