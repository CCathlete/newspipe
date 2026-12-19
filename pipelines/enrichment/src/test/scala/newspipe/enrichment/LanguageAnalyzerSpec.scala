package newspipe.enrichment

import newspipe.enrichment.application.ports.DetectedLanguage
import newspipe.enrichment.infrastructure.analyzers.LinguaLanguageDetector
import org.scalatest.funsuite.AnyFunSuite

final class LanguageAnalyzerSpec extends AnyFunSuite:
  private val detector: LinguaLanguageDetector = new LinguaLanguageDetector
  private val fixtures: List[(String, String)] = List(
    "en" -> "The government announced a new energy policy for the coming winter.",
    "de" -> "Die Regierung hat eine neue Energiepolitik für den kommenden Winter angekündigt.",
    "fr" -> "Le gouvernement a annoncé une nouvelle politique énergétique pour l'hiver prochain.",
    "es" -> "El gobierno anunció una nueva política energética para el próximo invierno.",
    "pt" -> "O governo anunciou uma nova política energética para o próximo inverno."
  )

  test("detects English, German, French, Spanish and Portuguese") {
    fixtures.foreach { case (expected, text) =>
      val detected: DetectedLanguage = detector.detect(text).toOption.get
      assert(detected.code == expected)
      assert(detected.confidence > 0.2)
    }
  }

  test("records und for empty input") {
    assert(detector.detect("   ").toOption.get.code == "und")
  }
