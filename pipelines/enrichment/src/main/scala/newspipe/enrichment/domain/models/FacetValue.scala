package newspipe.enrichment.domain.models

import io.circe.{Decoder, DecodingFailure, Encoder, Json}
import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}

final case class Term(label: String, score: Double)

sealed trait FacetValue

object FacetValue:
  final case class Text(value: String) extends FacetValue
  final case class Number(value: Double) extends FacetValue
  final case class Terms(values: List[Term]) extends FacetValue

  given Encoder[Term] = deriveEncoder
  given Decoder[Term] = deriveDecoder

  given Encoder[FacetValue] = Encoder.instance {
    case Text(value) => Json.obj("type" -> Json.fromString("text"), "value" -> Json.fromString(value))
    case Number(value) => Json.obj("type" -> Json.fromString("number"), "value" -> Json.fromDoubleOrNull(value))
    case Terms(values) => Json.obj("type" -> Json.fromString("terms"), "values" -> Encoder[List[Term]].apply(values))
  }

  given Decoder[FacetValue] = Decoder.instance { cursor =>
    cursor.downField("type").as[String].flatMap {
      case "text" => cursor.downField("value").as[String].map(Text.apply)
      case "number" => cursor.downField("value").as[Double].map(Number.apply)
      case "terms" => cursor.downField("values").as[List[Term]].map(Terms.apply)
      case other => Left(DecodingFailure("unknown facet type: " + other, cursor.history))
    }
  }
