package graphframes

import java.util.Locale
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object TournamentAnalytics {

  def subgraph(
                graph: GraphFrame,
                tournamentName: String,
                year: Int
              ): GraphFrame = {

    graph.filterEdges(
      lower(col("tourn_name")) ===
        tournamentName.trim.toLowerCase(Locale.ROOT) &&
        col("tourn_start_year") === year
    ).dropIsolatedVertices()
  }

  def results(graph: GraphFrame): DataFrame = {

    graph.triplets.select(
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
    ).orderBy(
      desc("round_order"),
      asc("Winner"),
      asc("Loser")
    )
  }

  def showTournamentResults(
                             graph: GraphFrame,
                             tournamentName: String,
                             year: Int
                           ): DataFrame = {

    val table = results(
      subgraph(graph, tournamentName, year)
    )

    val total = table.count()

    println(s"\nTournament: $tournamentName")
    println(s"Year: $year")
    println(s"Total matches: $total")

    table.show(total.toInt, false)

    table
  }

  def participants(graph: GraphFrame): DataFrame = {

    graph.vertices
      .select("id", "name", "country")
      .orderBy("name")
  }

  def matchDistribution(graph: GraphFrame): DataFrame = {

    graph.edges
      .groupBy("tourn_round", "tourn_round_order")
      .agg(count("*").as("total_matches"))
      .orderBy(desc("tourn_round_order"))
  }

  def showFinals(graph: GraphFrame): Unit = {

    println("\n========== ATP FINALS 2020 ==========")

    println(s"Total players: ${graph.vertices.count()}")
    println(s"Total matches: ${graph.edges.count()}")

    println("\n========== PARTICIPATING PLAYERS ==========")

    participants(graph).show(false)

    println("\n========== MATCH DISTRIBUTION ==========")

    matchDistribution(graph).show(false)
  }
}