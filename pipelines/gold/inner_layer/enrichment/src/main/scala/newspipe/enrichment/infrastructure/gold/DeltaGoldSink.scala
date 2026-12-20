package newspipe.enrichment.infrastructure.gold

import io.delta.tables.DeltaTable
import newspipe.enrichment.application.ports.GoldSink
import newspipe.enrichment.domain.models.BronzeUnit
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.functions.{col, lit}

final class DeltaGoldSink(spark: SparkSession, silverPath: String, goldPath: String) extends GoldSink:
  def aggregate(units: List[BronzeUnit]): Int =
    if units.isEmpty then 0
    else
      val days: List[String] = units.map(_.ingestedDate).distinct
      val silver: DataFrame = spark.read.format("delta").load(silverPath)
      val affected: DataFrame = silver.filter(col("ingested_date").isin(days*))
      val languages: DataFrame = affected.select("item_id", "ingested_date", "language").distinct()
        .select(col("ingested_date").as("day"), lit("language").as("dimension"), col("language").as("key"))
        .groupBy("day", "dimension", "key").count().withColumnRenamed("count", "total")
      val publishers: DataFrame = affected.select("item_id", "ingested_date", "publisher").distinct()
        .select(col("ingested_date").as("day"), lit("publisher").as("dimension"), col("publisher").as("key"))
        .groupBy("day", "dimension", "key").count().withColumnRenamed("count", "total")
      val topics: DataFrame = affected.filter(col("attribute") === "topics")
        .select(col("ingested_date").as("day"), lit("topic").as("dimension"), col("label").as("key"))
        .groupBy("day", "dimension", "key").count().withColumnRenamed("count", "total")
      val countries: DataFrame = affected.filter(col("attribute") === "countries")
        .select(col("ingested_date").as("day"), lit("country").as("dimension"), col("label").as("key"))
        .groupBy("day", "dimension", "key").count().withColumnRenamed("count", "total")
      val counters: DataFrame = languages.unionByName(publishers).unionByName(topics).unionByName(countries)
      if !DeltaTable.isDeltaTable(spark, goldPath) then
        counters.write.format("delta").mode("append").save(goldPath)
      else
        val quoted: String = days.map(day => "'" + day.replace("'", "''") + "'").mkString(", ")
        spark.sql(s"DELETE FROM delta.`$goldPath` WHERE day IN ($quoted)")
        counters.write.format("delta").mode("append").save(goldPath)
      counters.count().toInt
