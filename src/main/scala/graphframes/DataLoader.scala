package graphframes

import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions._

object DataLoader {

  def loadPlayers(spark: SparkSession): DataFrame = {

    spark.read
      .option("header", "true")
      .csv("data/player_overviews.csv")
      .select(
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
      )
      .dropDuplicates()
  }

  def loadMatches(spark: SparkSession): DataFrame = {

    spark.read
      .option("header", "true")
      .csv("data/match_scores_2020-2022.csv")
      .select(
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
  }

  def loadTournaments(spark: SparkSession): DataFrame = {

    spark.read
      .option("header", "true")
      .csv("data/tournaments_2020-2022.csv")
      .select(
        col("tourn_id"),
        col("tourn_name"),
        col("tourn_type"),
        col("tourn_start_year").cast("int"),
        col("tourn_ground"),
        col("tourn_location")
      )
  }

  def getMatchPlayerIds(matches: DataFrame): DataFrame = {

    matches
      .select(col("src").as("id"))
      .union(matches.select(col("dst").as("id")))
      .distinct()
  }

  def findMissingPlayers(
                          players: DataFrame,
                          matchPlayerIds: DataFrame
                        ): DataFrame = {

    matchPlayerIds.join(
      players.select("id"),
      Seq("id"),
      "left_anti"
    )
  }
}