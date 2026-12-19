package newspipe.ingestion.infrastructure.messagequeue

import io.circe.Encoder
import io.circe.generic.semiauto.deriveEncoder
import io.circe.syntax.*
import newspipe.ingestion.application.ports.RawPublisher
import newspipe.contract.Queue
import newspipe.ingestion.domain.models.RssItem

import java.time.Instant
import java.time.format.DateTimeFormatter
import scala.concurrent.duration.*

object QueueCodecs:
  given Encoder[Instant] = Encoder.encodeString.contramap(DateTimeFormatter.ISO_INSTANT.format)
  given Encoder[RssItem] = deriveEncoder[RssItem]

final class QueueRawPublisher(queue: Queue[String], timeout: FiniteDuration) extends RawPublisher:
  def publish(items: List[RssItem]): Unit =
    import QueueCodecs.given
    items.foreach(item => queue.publish(item.asJson.noSpaces, timeout))
