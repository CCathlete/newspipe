package newspipe.enrichment.application.services

import newspipe.enrichment.application.ports.*
import newspipe.contract.{LogLevel, LogProbe}
import newspipe.enrichment.domain.models.{BronzeUnit, Enrichment, FacetValue, RssItem, Term}
import newspipe.enrichment.domain.valueObjects.Language

import java.time.Instant
import scala.util.Try

final case class PollReport(merged: Int, enriched: Int, failed: Int)

final class EnrichmentService(
    consumer: RawConsumer,
    detector: LanguageDetector,
    analyzers: List[Analyzer],
    summarizer: Summarizer,
    bronze: BronzeMergeSink,
    silver: SilverSink,
    gold: GoldSink,
    probe: LogProbe
):
  private val MaxTextLength: Int = 20000

  def runOnce(now: Instant): PollReport =
    val items: List[RssItem] = consumer.poll().distinctBy(item => BronzeUnit.idFor(item))
    val units: List[BronzeUnit] = items.flatMap(item => enrich(item, now).toOption)
    val merged: Int = bronze.merge(units)
    val normalized: Int = silver.normalize(units)
    val aggregated: Int = gold.aggregate(units)
    consumer.commit()
    val failed: Int = items.size - units.size
    probe.emit("enrichment", LogLevel.Info, "poll wrote bronze=" + merged + " silver=" + normalized + " gold=" + aggregated + " failed=" + failed)
    PollReport(merged, units.size, failed)

  private def enrich(item: RssItem, now: Instant): Either[String, BronzeUnit] =
    val text: String = truncate(item.title + "\n" + item.description)
    detector.detect(text).map { language =>
      val input: AnalysisInput = AnalysisInput(BronzeUnit.idFor(item), item.title, text, language.code)
      val results: List[(String, Either[String, Map[String, FacetValue]])] =
        analyzers.map(analyzer => analyzer.name -> safe(analyzer.name)(analyzer.analyze(input)))
      val summary: Either[String, String] = safe(summarizer.name)(summarizer.summarize(item.title, text))
      val facets: Map[String, FacetValue] =
        results.collect { case (_, Right(values)) => values }.foldLeft(Map.empty[String, FacetValue])(_ ++ _)
      val diagnostics: List[Term] =
        results.collect { case (_, Left(error)) => Term(error, 1.0) } ++ summary.left.toOption.map(error => Term(error, 1.0)).toList
      val versions: Map[String, String] =
        (analyzers.map(analyzer => analyzer.name -> analyzer.version) ++ Map(detector.name -> detector.version, summarizer.name -> summarizer.version)).toMap
      val base: Map[String, FacetValue] =
        facets ++ Map(
          "language" -> FacetValue.Text(language.code),
          "language-confidence" -> FacetValue.Number(language.confidence)
        )
      val withDiagnostics: Map[String, FacetValue] =
        if diagnostics.isEmpty then base else base + ("diagnostics" -> FacetValue.Terms(diagnostics))
      BronzeUnit.fromRss(item, Enrichment(Language(language.code), summary.getOrElse(item.title), withDiagnostics, versions, now), now)
    }

  private def truncate(text: String): String =
    if text.length <= MaxTextLength then text else text.take(MaxTextLength)

  private def safe[A](name: String)(value: => Either[String, A]): Either[String, A] =
    Try(value).toEither match
      case Right(Right(result)) => Right(result)
      case Right(Left(error)) => Left(name + ": " + error)
      case Left(error) => Left(name + ": " + error.getClass.getSimpleName + ": " + Option(error.getMessage).getOrElse("no message"))
