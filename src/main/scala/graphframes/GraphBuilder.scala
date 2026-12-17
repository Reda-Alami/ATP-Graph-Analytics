package graphframes

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.graphframes.GraphFrame

object GraphBuilder {

  def build(
             players: DataFrame,
             matches: DataFrame,
             missingPlayers: DataFrame,
             matchPlayerIds: DataFrame
           ): GraphFrame = {

    val vertices = players
      .withColumn("profile_available", lit(true))
      .unionByName(
        missingPlayers
          .withColumn("profile_available", lit(false)),
        allowMissingColumns = true
      )
      .cache()

    require(
      vertices.filter(col("id").isNull).count() == 0,
      "Null vertex identifiers detected"
    )

    require(
      vertices.count() ==
        vertices.select("id").distinct().count(),
      "Duplicate vertex identifiers detected"
    )

    require(
      matches.filter(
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

    GraphFrame(vertices, matches)
  }

  def showStatistics(
                      graph: GraphFrame,
                      matchPlayerIds: DataFrame
                    ): Unit = {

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

    println("Unmatched edge identifiers: 0")
  }
}