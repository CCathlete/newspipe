package newspipe.logger

import io.circe.{Decoder, Encoder}
import io.circe.generic.semiauto.{deriveDecoder, deriveEncoder}

final case class LogEvent(sequence: Long, timestampMillis: Long, source: String, level: String, message: String)

object LogEvent:
  given Encoder[LogEvent] = deriveEncoder
  given Decoder[LogEvent] = deriveDecoder

final case class LogAck(accepted: Boolean, sequence: Long)

object LogAck:
  given Encoder[LogAck] = deriveEncoder
  given Decoder[LogAck] = deriveDecoder
