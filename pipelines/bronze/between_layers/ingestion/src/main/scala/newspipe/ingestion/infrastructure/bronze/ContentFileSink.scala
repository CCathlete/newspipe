package newspipe.ingestion.infrastructure.bronze

import io.circe.Encoder
import io.circe.syntax.*
import newspipe.ingestion.application.ports.BronzeSink
import newspipe.ingestion.domain.models.BronzeUnit
import org.apache.hadoop.fs.{FSDataOutputStream, FileSystem, Path}
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

import java.time.Instant

final case class ContentRecord(guid: String, feedUrl: String, title: String, link: String, publishedAt: Option[String], description: String)

object ContentRecord:
  given Encoder[ContentRecord] = Encoder.forProduct6("guid", "feedUrl", "title", "link", "publishedAt", "description")(
    record => (record.guid, record.feedUrl, record.title, record.link, record.publishedAt, record.description)
  )

  def from(unit: BronzeUnit): ContentRecord =
    ContentRecord(unit.id, unit.feedUrl, unit.title, unit.articleUrl, unit.publishedAt.map(_.toString), unit.content)

final class ContentFileSink(spark: SparkSession, contentPath: String, pointerPath: String) extends BronzeSink:
  def write(units: List[BronzeUnit]): Int =
    if units.isEmpty then 0
    else
      val storedAt: Instant = Instant.now()
      val rows: List[Row] = units.map { unit =>
        Row(writeContent(unit), unit.feedUrl, unit.id, storedAt.toString)
      }
      val schema: StructType = StructType(Array(
        StructField("pointer", StringType, nullable = false),
        StructField("feed_url", StringType, nullable = false),
        StructField("item_id", StringType, nullable = false),
        StructField("stored_at", StringType, nullable = false)
      ))
      val frame = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      frame.write.format("delta").mode("append").save(pointerPath)
      units.size

  def writeContent(unit: BronzeUnit): String =
    val path: Path = new Path(contentPath + "/" + fileName(unit.id))
    val fs: FileSystem = path.getFileSystem(spark.sparkContext.hadoopConfiguration)
    val out: FSDataOutputStream = fs.create(path, true)
    try out.write(ContentRecord.from(unit).asJson.noSpaces.getBytes("UTF-8")) finally out.close()
    fs.makeQualified(path).toString

  private def fileName(id: String): String =
    id.replaceAll("[^A-Za-z0-9_-]", "_") + ".json"
