package graphframes

import org.apache.spark.sql.SparkSession

object SparkConfig {

  def createSession(): SparkSession = {

    val spark = SparkSession.builder()
      .appName("ATP World Tour Analytics")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .config("spark.sql.shuffle.partitions", "8")
      .config("spark.sql.adaptive.enabled", "true")
      .config("spark.sql.adaptive.coalescePartitions.enabled", "true")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    spark.sparkContext.setCheckpointDir(
      "checkpoint/graphframes"
    )

    spark
  }
}