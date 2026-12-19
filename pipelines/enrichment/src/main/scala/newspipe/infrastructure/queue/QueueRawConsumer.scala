package newspipe.infrastructure.queue

import io.circe.Decoder
import io.circe.generic.semiauto.deriveDecoder
import io.circe.parser.decode
import newspipe.application.ports.RawConsumer
import newspipe.contract.{Queue, Queued}
import newspipe.domain.models.RssItem

import java.time.Instant

object QueueConsumerCodecs:
  given Decoder[Instant] = Decoder.decodeString.map(Instant.parse)
  given Decoder[RssItem] = deriveDecoder[RssItem]

final class QueueRawConsumer(queue: Queue[String], max: Int) extends RawConsumer:
  private var inFlight: List[Queued[String]] = Nil

  def poll(): List[RssItem] =
    import QueueConsumerCodecs.given
    inFlight = queue.poll(max)
    inFlight.flatMap(item => decode[RssItem](item.value).toOption)

  def commit(): Unit =
    inFlight.foreach(queue.commit)
    inFlight = Nil
