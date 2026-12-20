package newspipe.enrichment

import io.circe.parser.decode
import io.circe.syntax.*
import newspipe.enrichment.domain.models.{Enrichment, FacetValue, Term}
import newspipe.enrichment.domain.valueObjects.Language
import org.scalatest.funsuite.AnyFunSuite

import java.time.Instant

final class GenericCodecSpec extends AnyFunSuite:
  private val record: Enrichment = Enrichment(
    Language("en"),
    "A summary.",
    Map(
      "topics" -> FacetValue.Terms(List(Term("energy", 0.5), Term("trade", 0.25))),
      "sentiment" -> FacetValue.Text("neutral"),
      "language-confidence" -> FacetValue.Number(0.93)
    ),
    Map("topics" -> "tf-1", "sentiment" -> "lexicon-1"),
    Instant.parse("2026-12-18T00:00:00Z")
  )

  test("generic record round-trips through JSON") {
    val decoded = decode[Enrichment](record.asJson.noSpaces)
    assert(decoded == Right(record))
  }

  test("canonical facets JSON is stable and key-sorted") {
    val first: String = record.facetsJson
    val second: String = record.copy(facets = record.facets.toList.reverse.toMap).facetsJson
    assert(first == second)
    assert(first.startsWith("{\"language-confidence\""))
  }

  test("a new facet key needs no schema change") {
    val extended: Enrichment = record.copy(facets = record.facets + ("custom-analyzer" -> FacetValue.Text("value")))
    val decoded = decode[Enrichment](extended.asJson.noSpaces)
    assert(decoded.toOption.exists(_.facets.contains("custom-analyzer")))
  }
