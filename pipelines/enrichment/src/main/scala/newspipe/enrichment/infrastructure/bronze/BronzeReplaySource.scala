package newspipe.enrichment.infrastructure.bronze

import newspipe.contract.{LogLevel, LogProbe}
import newspipe.enrichment.domain.models.RssItem
import org.apache.spark.sql.{Row, SparkSession}

import java.time.Instant
import scala.util.{Failure, Success, Try}

final class BronzeReplaySource(spark: SparkSession, bronzePath: String, probe: LogProbe):
  def load(): List[RssItem] =
    val rows: Try[Array[Row]] = Try {
      spark.read.format("delta").load(bronzePath)
        .select("id", "feed_url", "article_url", "title", "content", "published_at")
        .where("language IS NULL OR language = 'und'")
        .collect()
    }
    rows match
      case Success(collected) => collected.toList.map(toItem)
      case Failure(error) =>
        probe.emit("enrichment", LogLevel.Warn, "bronze replay failed at " + bronzePath + ": " + error.getClass.getSimpleName + ": " + Option(error.getMessage).getOrElse(""))
        Nil

  private def toItem(row: Row): RssItem =
    RssItem(
      guid = row.getAs[String]("id"),
      feedUrl = row.getAs[String]("feed_url"),
      title = row.getAs[String]("title"),
      link = row.getAs[String]("article_url"),
      publishedAt = Option(row.getAs[String]("published_at")).map(Instant.parse),
      description = Option(row.getAs[String]("content")).getOrElse("")
    )
