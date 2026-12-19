package newspipe.infrastructure.queue

import newspipe.application.ports.RawConsumer
import newspipe.domain.models.RssItem

final class ReplayingRawConsumer(primary: RawConsumer, replay: List[RssItem]) extends RawConsumer:
  private var pending: List[RssItem] = replay

  def poll(): List[RssItem] =
    if pending.nonEmpty then
      val batch: List[RssItem] = pending
      pending = Nil
      batch
    else primary.poll()

  def commit(): Unit = primary.commit()
