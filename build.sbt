name := "ATP-Graph-Analytics"

version := "1.0.0"

scalaVersion := "2.12.18"

libraryDependencies ++= Seq(
  "org.apache.spark" %% "spark-core" % "3.5.0",
  "org.apache.spark" %% "spark-sql" % "3.5.0",
  "org.apache.spark" %% "spark-graphx" % "3.5.0",
  "io.graphframes" %% "graphframes-spark3" % "0.9.3"
)

Compile / run / fork := true

Compile / run / javaOptions ++= Seq(
  "-Xms512m",
  "-Xmx2g",
  "-XX:+UnlockExperimentalVMOptions",
  "-XX:-UseJVMCICompiler"
)