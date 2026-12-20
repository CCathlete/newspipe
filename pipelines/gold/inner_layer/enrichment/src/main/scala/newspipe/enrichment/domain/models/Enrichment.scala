package newspipe.enrichment.domain.models

import io.circe.{Decoder, Encoder, Json, JsonObject}
import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}
import io.circe.syntax.*
import newspipe.enrichment.domain.valueObjects.Language

import java.time.Instant

final case class Enrichment(
    language: Language,
    summary: String,
    facets: Map[String, FacetValue],
    analyzerVersions: Map[String, String],
    enrichedAt: Instant
):
  def canonicalFacets: Json =
    Json.fromJsonObject(
      JsonObject.fromIterable(
        facets.toList.sortBy { case (key, _) => key }.map { case (key, value) => key -> value.asJson }
      )
    )

  def facetsJson: String = canonicalFacets.noSpaces

  def versionsJson: String =
    Json.fromJsonObject(
      JsonObject.fromIterable(
        analyzerVersions.toList.sortBy { case (key, _) => key }.map { case (key, value) => key -> Json.fromString(value) }
      )
    ).noSpaces

object Enrichment:
  private given Encoder[Instant] = Encoder.encodeString.contramap(_.toString)
  private given Decoder[Instant] = Decoder.decodeString.map(Instant.parse)

  given Encoder[Enrichment] = deriveEncoder
  given Decoder[Enrichment] = deriveDecoder

  def empty(enrichedAt: Instant): Enrichment =
    Enrichment(Language.Undetermined, "", Map.empty[String, FacetValue], Map.empty[String, String], enrichedAt)
