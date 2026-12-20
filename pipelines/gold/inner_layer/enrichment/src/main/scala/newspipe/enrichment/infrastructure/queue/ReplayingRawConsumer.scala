package newspipe.enrichment.infrastructure.queue

import newspipe.enrichment.application.ports.RawConsumer
import newspipe.enrichment.domain.models.RssItem

final class ReplayingRawConsumer(primary: RawConsumer, replay: List[RssItem]) extends RawConsumer:
  private var pending: List[RssItem] = replay

  def poll(): List[RssItem] =
    if pending.nonEmpty then
      val batch: List[RssItem] = pending
      pending = Nil
      batch
    else primary.poll()

  def commit(): Unit = primary.commit()
