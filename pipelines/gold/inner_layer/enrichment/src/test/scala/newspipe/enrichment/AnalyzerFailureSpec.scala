package newspipe.enrichment

import newspipe.enrichment.application.ports.*
import newspipe.enrichment.application.services.EnrichmentService
import newspipe.contract.LogLevel
import newspipe.enrichment.domain.models.*
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant

final class AnalyzerFailureSpec extends AnyFunSuite:
  private val now: Instant = Instant.parse("2026-12-18T00:00:00Z")
  private val items: List[RssItem] = List(
    RssItem("g1", "https://example.org/rss", "First", "https://example.org/1", None, "Storm hits the coast."),
    RssItem("g2", "https://example.org/rss", "Second", "https://example.org/2", None, "Talks resume in Berlin.")
  )

  private final class BatchConsumer extends RawConsumer:
    def poll(): List[RssItem] = items
    def commit(): Unit = ()

  private final class MemoryBronze extends BronzeMergeSink:
    var units: List[BronzeUnit] = Nil
    def merge(values: List[BronzeUnit]): Int =
      units = values
      values.size

  private final class ThrowingAnalyzer extends Analyzer:
    def name: String = "throwing"
    def version: String = "1"
    def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] = throw new IllegalStateException("boom")

  private final class RejectingAnalyzer extends Analyzer:
    def name: String = "rejecting"
    def version: String = "1"
    def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] = Left("malformed payload")

  private final class FixedDetector extends LanguageDetector:
    def name: String = "language"
    def version: String = "test"
    def detect(text: String): Either[String, DetectedLanguage] = Right(DetectedLanguage("en", 1.0))

  private final class FixedSummary extends Summarizer:
    def name: String = "summary"
    def version: String = "test"
    def summarize(title: String, body: String): Either[String, String] = Right(title)

  test("a throwing and a rejecting analyzer become diagnostics without aborting the batch") {
    val bronze: MemoryBronze = new MemoryBronze
    val probe: RecordingProbe = new RecordingProbe
    val service: EnrichmentService = new EnrichmentService(
      new BatchConsumer,
      new FixedDetector,
      List(new ThrowingAnalyzer, new RejectingAnalyzer),
      new FixedSummary,
      bronze,
      new SilverSink { def normalize(values: List[BronzeUnit]): Int = values.size },
      new GoldSink { def aggregate(values: List[BronzeUnit]): Int = values.size },
      probe
    )
    val report = service.runOnce(now)
    assert(report.enriched == 2)
    assert(report.failed == 0)
    assert(bronze.units.size == 2)
    assert(probe.events.exists { case (source, level, message) =>
      source == "enrichment" && level == LogLevel.Info && message.contains("poll wrote bronze=")
    })
    bronze.units.foreach { unit =>
      val diagnostics: Option[FacetValue] = unit.enrichment.facets.get("diagnostics")
      assert(diagnostics.exists {
        case FacetValue.Terms(terms) => terms.size == 2 && terms.exists(_.label.contains("throwing"))
        case _ => false
      })
    }
  }
