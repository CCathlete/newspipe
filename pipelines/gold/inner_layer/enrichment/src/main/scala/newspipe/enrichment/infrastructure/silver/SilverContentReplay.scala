package newspipe.enrichment.infrastructure.silver

import io.circe.{Decoder, parser}
import newspipe.contract.{LogLevel, LogProbe}
import newspipe.enrichment.domain.models.RssItem
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path}
import org.apache.spark.sql.{Row, SparkSession}

import java.time.Instant
import scala.util.{Failure, Success, Try}

private final case class ContentRecord(guid: String, feedUrl: String, title: String, link: String, publishedAt: Option[String], description: String)

private object ContentRecord:
  given Decoder[ContentRecord] = Decoder.forProduct6("guid", "feedUrl", "title", "link", "publishedAt", "description")(ContentRecord.apply)

final class SilverContentReplay(spark: SparkSession, contentPath: String, probe: LogProbe):
  private val hadoop: Configuration = spark.sparkContext.hadoopConfiguration

  def load(): List[RssItem] =
    val rows: Try[Array[Row]] = Try {
      spark.read.format("delta").load(contentPath).select("pointer").distinct().collect()
    }
    rows match
      case Failure(error) =>
        probe.emit("enrichment", LogLevel.Warn, "silver content replay failed at " + contentPath + ": " + error.getClass.getSimpleName + ": " + Option(error.getMessage).getOrElse(""))
        Nil
      case Success(pointers) => pointers.toList.flatMap(row => read(row.getString(0)))

  private def read(pointer: String): Option[RssItem] =
    val raw: Either[String, Array[Byte]] = Try {
      val path: Path = new Path(pointer)
      val stream: FSDataInputStream = path.getFileSystem(hadoop).open(path)
      try stream.readAllBytes() finally stream.close()
    }.toEither.left.map(error => pointer + ": " + error.getMessage)
    val decoded: Either[String, ContentRecord] = for
      bytes <- raw
      json <- parser.parse(new String(bytes, "UTF-8")).left.map(_.getMessage)
      record <- json.as[ContentRecord].left.map(_.getMessage)
    yield record
    decoded match
      case Right(record) => Some(RssItem(record.guid, record.feedUrl, record.title, record.link, record.publishedAt.map(Instant.parse), record.description))
      case Left(error) =>
        probe.emit("enrichment", LogLevel.Warn, "silver content unreadable at " + pointer + ": " + error)
        None
