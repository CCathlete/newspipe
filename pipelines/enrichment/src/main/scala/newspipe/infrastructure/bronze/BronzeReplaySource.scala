package newspipe.infrastructure.bronze

import newspipe.domain.models.RssItem
import org.apache.spark.sql.{Row, SparkSession}

import java.time.Instant
import scala.util.Try

final class BronzeReplaySource(spark: SparkSession, bronzePath: String):
  def load(): List[RssItem] =
    Try {
      val rows: Array[Row] = spark.read.format("delta").load(bronzePath)
        .select("id", "feed_url", "article_url", "title", "content", "published_at")
        .where("language IS NULL OR language = 'und'")
        .collect()
      rows.toList.map(toItem)
    }.getOrElse(Nil)

  private def toItem(row: Row): RssItem =
    RssItem(
      guid = row.getAs[String]("id"),
      feedUrl = row.getAs[String]("feed_url"),
      title = row.getAs[String]("title"),
      link = row.getAs[String]("article_url"),
      publishedAt = Option(row.getAs[String]("published_at")).map(Instant.parse),
      description = Option(row.getAs[String]("content")).getOrElse("")
    )
