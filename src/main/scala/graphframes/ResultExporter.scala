package graphframes

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.ArrayType

object ResultExporter {

  def csv(
           data: DataFrame,
           name: String,
           outputDir: String = "results/graphframes"
         ): Unit = {

    val flatData = data.schema.fields.foldLeft(data) {
      (df, field) =>

        field.dataType match {

          case _: ArrayType =>
            df.withColumn(
              field.name,
              concat_ws("; ", col(field.name))
            )

          case _ => df
        }
    }

    val path = s"$outputDir/$name"

    flatData
      .coalesce(1)
      .write
      .mode("overwrite")
      .option("header", "true")
      .csv(path)

    println(s"Results exported to: $path")
  }
}