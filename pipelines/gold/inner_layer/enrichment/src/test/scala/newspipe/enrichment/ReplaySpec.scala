package newspipe.enrichment

import newspipe.enrichment.application.ports.RawConsumer
import newspipe.enrichment.domain.models.RssItem
import newspipe.enrichment.infrastructure.queue.ReplayingRawConsumer
import org.scalatest.funsuite.AnyFunSuite

final class ReplaySpec extends AnyFunSuite:
  private final class StubConsumer(batches: List[List[RssItem]]) extends RawConsumer:
    private var remaining: List[List[RssItem]] = batches
    var commits: Int = 0
    def poll(): List[RssItem] =
      remaining match
        case head :: tail =>
          remaining = tail
          head
        case Nil => Nil
    def commit(): Unit = commits += 1

  private def item(guid: String): RssItem =
    RssItem(guid, "http://feed", "title " + guid, "http://article/" + guid, None, "body")

  test("replay is served once before the live queue"):
    val primary: StubConsumer = new StubConsumer(List(List(item("live"))))
    val consumer: ReplayingRawConsumer = new ReplayingRawConsumer(primary, List(item("bronze")))
    assert(consumer.poll().map(_.guid) == List("bronze"))
    assert(consumer.poll().map(_.guid) == List("live"))

  test("commit is delegated to the live consumer"):
    val primary: StubConsumer = new StubConsumer(Nil)
    val consumer: ReplayingRawConsumer = new ReplayingRawConsumer(primary, Nil)
    consumer.commit()
    assert(primary.commits == 1)
