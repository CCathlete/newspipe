package newspipe.enrichment.infrastructure.gold

import io.delta.tables.DeltaTable
import newspipe.enrichment.application.ports.GoldSink
import newspipe.enrichment.domain.models.BronzeUnit
import newspipe.enrichment.infrastructure.silver.{FacetFlattener, SilverRow}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

final class DeltaGoldSink(spark: SparkSession, goldPath: String) extends GoldSink:
  private val dimensions: Map[String, String] = Map("language" -> "language", "publisher" -> "publisher", "topics" -> "topic", "countries" -> "country")

  def aggregate(units: List[BronzeUnit]): Int =
    if units.isEmpty then 0
    else
      val days: List[String] = units.map(_.ingestedDate).distinct
      val rows: List[SilverRow] = units.flatMap(FacetFlattener.rows)
      val counters: List[(String, String, String, Long)] = rows
        .filter(row => dimensions.contains(row.attribute))
        .map(row => (row.ingestedDate, dimensions(row.attribute), row.label))
        .groupBy(identity).map { case (key, group) => (key._1, key._2, key._3, group.size.toLong) }.toList
        .sortBy { case (day, dimension, key, _) => (day, dimension, key) }
      val counterRows: List[Row] = counters.map { case (day, dimension, key, total) => Row(day, dimension, key, total) }
      val schema: StructType = StructType(Array(
        StructField("day", StringType, nullable = false),
        StructField("dimension", StringType, nullable = false),
        StructField("key", StringType, nullable = false),
        StructField("total", LongType, nullable = false)
      ))
      val frame = spark.createDataFrame(spark.sparkContext.parallelize(counterRows), schema)
      if !DeltaTable.isDeltaTable(spark, goldPath) then frame.write.format("delta").mode("append").save(goldPath)
      else
        val quoted: String = days.map(day => "'" + day.replace("'", "''") + "'").mkString(", ")
        spark.sql(s"DELETE FROM delta.`$goldPath` WHERE day IN ($quoted)")
        frame.write.format("delta").mode("append").save(goldPath)
      counters.size
