package newspipe.enrichment.domain.valueObjects

import io.circe.{Decoder, Encoder}

opaque type Language = String

object Language:
  val Undetermined: Language = "und"

  def apply(code: String): Language = code.trim.toLowerCase

  extension (language: Language) def value: String = language

  given Encoder[Language] = Encoder.encodeString.contramap(_.value)
  given Decoder[Language] = Decoder.decodeString.map(Language.apply)
