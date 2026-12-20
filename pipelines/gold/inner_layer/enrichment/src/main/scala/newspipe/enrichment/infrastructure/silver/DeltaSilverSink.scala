package newspipe.enrichment.infrastructure.silver

import io.delta.tables.DeltaTable
import newspipe.enrichment.application.ports.SilverSink
import newspipe.enrichment.domain.models.{BronzeUnit, FacetValue}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

final case class SilverRow(itemId: String, publisher: String, language: String, ingestedDate: String, attribute: String, label: String, score: Double)

object FacetFlattener:
  def rows(unit: BronzeUnit): List[SilverRow] =
    val base: List[SilverRow] = List(
      SilverRow(unit.id, unit.publisher, unit.enrichment.language.value, unit.ingestedDate, "language", unit.enrichment.language.value, 1.0),
      SilverRow(unit.id, unit.publisher, unit.enrichment.language.value, unit.ingestedDate, "publisher", unit.publisher, 1.0)
    )
    val facets: List[SilverRow] = unit.enrichment.facets.toList.sortBy { case (attribute, _) => attribute }.flatMap { case (attribute, value) =>
      value match
        case FacetValue.Text(text) =>
          List(SilverRow(unit.id, unit.publisher, unit.enrichment.language.value, unit.ingestedDate, attribute, text, 1.0))
        case FacetValue.Number(number) =>
          List(SilverRow(unit.id, unit.publisher, unit.enrichment.language.value, unit.ingestedDate, attribute, number.toString, number))
        case FacetValue.Terms(terms) =>
          terms.map(term => SilverRow(unit.id, unit.publisher, unit.enrichment.language.value, unit.ingestedDate, attribute, term.label, term.score))
    }
    (base ++ facets).distinct

final class DeltaSilverSink(spark: SparkSession, silverPath: String) extends SilverSink:
  def normalize(units: List[BronzeUnit]): Int =
    if units.isEmpty then 0
    else
      val rows: List[SilverRow] = units.flatMap(FacetFlattener.rows).distinct
      val rowData: List[Row] = rows.map(row => Row(row.itemId, row.publisher, row.language, row.ingestedDate, row.attribute, row.label, row.score))
      val schema: StructType = StructType(Array(
        StructField("item_id", StringType, nullable = false),
        StructField("publisher", StringType, nullable = false),
        StructField("language", StringType, nullable = false),
        StructField("ingested_date", StringType, nullable = false),
        StructField("attribute", StringType, nullable = false),
        StructField("label", StringType, nullable = false),
        StructField("score", DoubleType, nullable = false)
      ))
      val updates = spark.createDataFrame(spark.sparkContext.parallelize(rowData), schema)
      if !DeltaTable.isDeltaTable(spark, silverPath) then
        updates.write.format("delta").mode("append").save(silverPath)
      else
        val ids: List[String] = rows.map(_.itemId).distinct
        val quoted: String = ids.map(id => "'" + id.replace("'", "''") + "'").mkString(", ")
        spark.sql(s"DELETE FROM delta.`$silverPath` WHERE item_id IN ($quoted)")
        updates.write.format("delta").mode("append").save(silverPath)
      rows.size
