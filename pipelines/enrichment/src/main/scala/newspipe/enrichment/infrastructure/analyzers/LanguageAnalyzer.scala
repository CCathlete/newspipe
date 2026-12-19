package newspipe.enrichment.infrastructure.analyzers

import com.github.pemistahl.lingua.api.{Language, LanguageDetector, LanguageDetectorBuilder}
import newspipe.enrichment.application.ports.{DetectedLanguage, LanguageDetector as LanguageDetectorPort}

import scala.jdk.CollectionConverters.*

final class LinguaLanguageDetector extends LanguageDetectorPort:
  private val detector: LanguageDetector = LanguageDetectorBuilder.fromAllLanguages().build()

  def name: String = "language"
  def version: String = "lingua-1.2.2"

  def detect(text: String): Either[String, DetectedLanguage] =
    val cleaned: String = text.trim
    if cleaned.isEmpty then Right(DetectedLanguage("und", 0.0))
    else
      val values: Map[Language, Double] =
        detector
          .computeLanguageConfidenceValues(cleaned)
          .asScala
          .iterator
          .map { case (language, confidence) => (language, confidence.doubleValue) }
          .toMap
      values.maxByOption { case (_, confidence) => confidence } match
        case None => Right(DetectedLanguage("und", 0.0))
        case Some((language, confidence)) =>
          if confidence < 0.20 then Right(DetectedLanguage("und", confidence))
          else Right(DetectedLanguage(language.getIsoCode639_1.toString.toLowerCase, confidence))
