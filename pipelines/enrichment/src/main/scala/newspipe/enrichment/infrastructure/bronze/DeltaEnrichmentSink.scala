package newspipe.enrichment.infrastructure.bronze

import io.delta.tables.DeltaTable
import newspipe.enrichment.application.ports.BronzeMergeSink
import newspipe.enrichment.domain.models.BronzeUnit
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

final class DeltaEnrichmentSink(spark: SparkSession, bronzePath: String) extends BronzeMergeSink:
  def merge(units: List[BronzeUnit]): Int =
    if units.isEmpty then 0
    else
      val rows: List[Row] = units.map { unit =>
        Row(
          unit.id,
          unit.publisher,
          unit.feedUrl,
          unit.articleUrl,
          unit.title,
          unit.publishedAt.map(_.toString).orNull,
          unit.ingestedAt.toString,
          unit.ingestedDate,
          unit.enrichment.language.value,
          unit.enrichment.summary,
          unit.enrichment.facetsJson,
          unit.enrichment.versionsJson,
          unit.enrichment.enrichedAt.toString
        )
      }
      val schema: StructType = StructType(Array(
        StructField("id", StringType, nullable = false),
        StructField("publisher", StringType, nullable = false),
        StructField("feed_url", StringType, nullable = false),
        StructField("article_url", StringType, nullable = false),
        StructField("title", StringType, nullable = false),
        StructField("published_at", StringType, nullable = true),
        StructField("ingested_at", StringType, nullable = false),
        StructField("ingested_date", StringType, nullable = false),
        StructField("language", StringType, nullable = false),
        StructField("summary", StringType, nullable = false),
        StructField("payload", StringType, nullable = false),
        StructField("analyzer_versions", StringType, nullable = false),
        StructField("enriched_at", StringType, nullable = false)
      ))
      val updates = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      if !DeltaTable.isDeltaTable(spark, bronzePath) then
        updates.write.format("delta").mode("append").save(bronzePath)
      else
        updates.createOrReplaceTempView("bronze_updates")
        spark.sql(
          s"""MERGE INTO delta.`$bronzePath` AS bronze
             |USING bronze_updates AS updates
             |ON bronze.id = updates.id
             |WHEN MATCHED THEN UPDATE SET
             |  bronze.publisher = updates.publisher,
             |  bronze.feed_url = updates.feed_url,
             |  bronze.article_url = updates.article_url,
             |  bronze.title = updates.title,
             |  bronze.published_at = updates.published_at,
             |  bronze.ingested_at = updates.ingested_at,
             |  bronze.ingested_date = updates.ingested_date,
             |  bronze.language = updates.language,
             |  bronze.summary = updates.summary,
             |  bronze.payload = updates.payload,
             |  bronze.analyzer_versions = updates.analyzer_versions,
             |  bronze.enriched_at = updates.enriched_at
             |WHEN NOT MATCHED THEN INSERT *""".stripMargin
        ).count()
      units.size
