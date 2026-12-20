package newspipe.tosilver.infrastructure.silver

import io.delta.tables.DeltaTable
import newspipe.tosilver.application.ports.ContentTableSink
import newspipe.tosilver.domain.models.SilverContent
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

import java.time.Instant
import scala.util.Try

final class DeltaContentTableSink(spark: SparkSession, path: String) extends ContentTableSink:
  def merge(contents: List[SilverContent]): Either[String, Int] =
    if contents.isEmpty then Right(0)
    else Try {
      val writtenAt: String = Instant.now().toString
      val rows: List[Row] = contents.map(content => Row(content.contentId, content.pointer, content.contentLength, content.memberCount, writtenAt))
      val schema: StructType = StructType(Array(
        StructField("content_id", StringType, nullable = false),
        StructField("pointer", StringType, nullable = false),
        StructField("content_length", LongType, nullable = false),
        StructField("member_count", IntegerType, nullable = false),
        StructField("written_at", StringType, nullable = false)
      ))
      val updates = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      if !DeltaTable.isDeltaTable(spark, path) then updates.write.format("delta").mode("append").save(path)
      else
        updates.createOrReplaceTempView("content_updates")
        spark.sql(
          "MERGE INTO delta.`" + path + "` AS content USING content_updates AS updates ON content.content_id = updates.content_id " +
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        ).count()
      contents.size
    }.toEither.left.map(error => path + ": " + error.getMessage)
