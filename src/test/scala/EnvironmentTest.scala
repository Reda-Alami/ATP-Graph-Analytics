import org.apache.spark.sql.SparkSession
import org.apache.spark.graphx.{Graph, Edge}
import org.graphframes.GraphFrame

object EnvironmentTest {

  def main(args: Array[String]): Unit = {

    val spark = SparkSession.builder()
      .appName("ATP Graph Analytics - Environment Test")
      .master("local[2]")
      .config("spark.ui.enabled", "false")
      .getOrCreate()

    spark.sparkContext.setLogLevel("ERROR")

    import spark.implicits._

    println("\n========== ENVIRONMENT ==========")
    println(s"Spark version: ${spark.version}")
    println(s"Scala version: ${scala.util.Properties.versionNumberString}")

    // GraphX test

    val players = spark.sparkContext.parallelize(
      Seq(
        (1L, "Djokovic"),
        (2L, "Federer"),
        (3L, "Nadal")
      )
    )

    val matches = spark.sparkContext.parallelize(
      Seq(
        Edge(1L, 2L, 1),
        Edge(2L, 3L, 1)
      )
    )

    val graphX = Graph(players, matches)

    println("\n========== GRAPHX TEST ==========")
    println(s"Vertices: ${graphX.numVertices}")
    println(s"Edges: ${graphX.numEdges}")

    graphX.triplets.collect().foreach { t =>
      println(s"${t.srcAttr} defeated ${t.dstAttr}")
    }

    require(graphX.numVertices == 3)
    require(graphX.numEdges == 2)

    println("GraphX: SUCCESS")

    // GraphFrames test

    val vertices = Seq(
      ("1", "Djokovic"),
      ("2", "Federer"),
      ("3", "Nadal")
    ).toDF("id", "name")

    val edges = Seq(
      ("1", "2", "victory"),
      ("2", "3", "victory")
    ).toDF("src", "dst", "relationship")

    val graphFrame = GraphFrame(vertices, edges)

    println("\n========== GRAPHFRAMES TEST ==========")

    graphFrame.vertices.show(false)
    graphFrame.edges.show(false)
    graphFrame.degrees.show(false)

    require(graphFrame.vertices.count() == 3)
    require(graphFrame.edges.count() == 2)

    println("GraphFrames: SUCCESS")

    println("\n========== ALL TESTS PASSED ==========")

    spark.stop()
  }
}
