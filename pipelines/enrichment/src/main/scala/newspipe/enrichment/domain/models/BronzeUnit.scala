package newspipe.enrichment.domain.models

import io.circe.syntax.*

import java.net.URI
import java.time.Instant
import java.time.ZoneOffset

final case class BronzeUnit(
    id: String,
    publisher: String,
    feedUrl: String,
    articleUrl: String,
    title: String,
    publishedAt: Option[Instant],
    ingestedAt: Instant,
    enrichment: Enrichment
):
  def payload: String = enrichment.asJson.noSpaces

  def ingestedDate: String = ingestedAt.atZone(ZoneOffset.UTC).toLocalDate.toString

object BronzeUnit:
  def fromRss(item: RssItem, enrichment: Enrichment, now: Instant): BronzeUnit =
    BronzeUnit(
      id = idFor(item),
      publisher = publisherFor(item.feedUrl),
      feedUrl = item.feedUrl,
      articleUrl = item.link,
      title = item.title,
      publishedAt = item.publishedAt,
      ingestedAt = now,
      enrichment = enrichment
    )

  def idFor(item: RssItem): String =
    val base = if item.guid.nonEmpty then item.guid else item.link
    s"${item.feedUrl.hashCode.toHexString}-${Integer.toUnsignedString(base.hashCode)}"

  def publisherFor(feedUrl: String): String =
    val host: Option[String] = scala.util.Try(URI.create(feedUrl).getHost).toOption.flatMap(Option(_))
    host.filter(_.nonEmpty).getOrElse("unknown")
