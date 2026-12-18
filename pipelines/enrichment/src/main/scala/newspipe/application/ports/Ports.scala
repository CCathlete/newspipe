package newspipe.application.ports

import newspipe.domain.models.{BronzeUnit, FacetValue, RssItem}

final case class AnalysisInput(itemId: String, title: String, body: String, language: String)

final case class DetectedLanguage(code: String, confidence: Double)

trait RssSource:
  def fetch(): List[RssItem]

trait LanguageDetector:
  def name: String
  def version: String
  def detect(text: String): Either[String, DetectedLanguage]

trait Analyzer:
  def name: String
  def version: String
  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]]

trait Summarizer:
  def name: String
  def version: String
  def summarize(title: String, body: String): Either[String, String]

trait BronzeMergeSink:
  def merge(units: List[BronzeUnit]): Int

trait SilverSink:
  def normalize(units: List[BronzeUnit]): Int

trait GoldSink:
  def aggregate(units: List[BronzeUnit]): Int

trait RawConsumer:
  def poll(): List[RssItem]
  def commit(): Unit

sealed trait ProbeResult

object ProbeResult:
  case object Ready extends ProbeResult
  final case class NotReady(dependency: String, detail: String) extends ProbeResult

trait DependencyProbe:
  def name: String
  def check(): ProbeResult

trait KafkaReadinessProbe extends DependencyProbe

trait ObjectStoreReadinessProbe extends DependencyProbe
