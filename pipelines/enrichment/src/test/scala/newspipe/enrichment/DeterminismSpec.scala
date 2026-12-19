package newspipe.enrichment

import newspipe.enrichment.application.ports.*
import newspipe.enrichment.application.services.EnrichmentService
import newspipe.enrichment.domain.models.{BronzeUnit, RssItem}
import newspipe.enrichment.infrastructure.analyzers.*
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant

final class DeterminismSpec extends AnyFunSuite:
  private val now: Instant = Instant.parse("2026-12-18T00:00:00Z")
  private val item: RssItem = RssItem(
    "guid-1",
    "https://example.org/rss",
    "Energy talks resume",
    "https://example.org/a",
    None,
    "Energy talks resume after the storm. The minister met the union in Berlin. A new agreement is expected."
  )

  private final class SingleConsumer extends RawConsumer:
    def poll(): List[RssItem] = List(item)
    def commit(): Unit = ()

  private final class MemoryBronze extends BronzeMergeSink:
    var units: List[BronzeUnit] = Nil
    def merge(values: List[BronzeUnit]): Int =
      units = values
      values.size

  private final class MemorySilver extends SilverSink:
    def normalize(values: List[BronzeUnit]): Int = values.size

  private final class MemoryGold extends GoldSink:
    def aggregate(values: List[BronzeUnit]): Int = values.size

  private def run(): MemoryBronze =
    val bronze: MemoryBronze = new MemoryBronze
    val service: EnrichmentService = new EnrichmentService(
      new SingleConsumer,
      new LinguaLanguageDetector,
      List(new KeywordTopics(), new LexiconSentiment(), new RuleUrgency(), new GazetteerEntities(), new GazetteerGeoArea(), new SimHashFingerprint()),
      new LeadSummary(),
      bronze,
      new MemorySilver,
      new MemoryGold,
      new RecordingProbe
    )
    service.runOnce(now)
    bronze

  test("the same fixture batch yields byte-identical facets JSON") {
    val first: String = run().units.head.enrichment.facetsJson
    val second: String = run().units.head.enrichment.facetsJson
    assert(first == second)
  }
