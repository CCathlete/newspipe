package newspipe.enrichment.infrastructure.analyzers

import newspipe.enrichment.application.ports.{AnalysisInput, Analyzer}
import newspipe.enrichment.domain.models.{FacetValue, Term}

object Gazetteer:
  val Countries: List[(String, String)] = List(
    ("germany", "DE"), ("france", "FR"), ("spain", "ES"), ("portugal", "PT"), ("brazil", "BR"),
    ("united states", "US"), ("canada", "CA"), ("mexico", "MX"), ("argentina", "AR"),
    ("united kingdom", "GB"), ("ireland", "IE"), ("italy", "IT"), ("netherlands", "NL"),
    ("belgium", "BE"), ("switzerland", "CH"), ("austria", "AT"), ("poland", "PL"),
    ("russia", "RU"), ("ukraine", "UA"), ("turkey", "TR"), ("india", "IN"), ("china", "CN"),
    ("japan", "JP"), ("south korea", "KR"), ("australia", "AU"), ("south africa", "ZA"),
    ("nigeria", "NG"), ("kenya", "KE"), ("egypt", "EG"), ("israel", "IL"), ("iran", "IR")
  )

  val Regions: Map[String, String] = Map(
    "DE" -> "Europe", "FR" -> "Europe", "ES" -> "Europe", "PT" -> "Europe", "GB" -> "Europe",
    "IE" -> "Europe", "IT" -> "Europe", "NL" -> "Europe", "BE" -> "Europe", "CH" -> "Europe",
    "AT" -> "Europe", "PL" -> "Europe", "RU" -> "Europe", "UA" -> "Europe",
    "US" -> "North America", "CA" -> "North America", "MX" -> "North America",
    "BR" -> "South America", "AR" -> "South America",
    "IN" -> "Asia", "CN" -> "Asia", "JP" -> "Asia", "KR" -> "Asia", "TR" -> "Asia", "IL" -> "Asia", "IR" -> "Asia",
    "AU" -> "Oceania", "ZA" -> "Africa", "NG" -> "Africa", "KE" -> "Africa", "EG" -> "Africa"
  )

  val Actors: List[(String, String)] = List(
    ("nato", "NATO"), ("united nations", "UN"), ("european union", "EU"),
    ("world health organization", "WHO"), ("international monetary fund", "IMF"),
    ("world bank", "World Bank"), ("red cross", "Red Cross")
  )

  def normalized(title: String, body: String): String =
    " " + (title + " " + body).toLowerCase.split("[^\\p{L}]+").filter(_.nonEmpty).mkString(" ") + " "

final class GazetteerEntities extends Analyzer:
  def name: String = "entities"
  def version: String = "gazetteer-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    val text: String = Gazetteer.normalized(input.title, input.body)
    val countries: List[Term] = Gazetteer.Countries.filter { case (name, _) => text.contains(" " + name + " ") }.map { case (_, code) => Term(code, 1.0) }
    val actors: List[Term] = Gazetteer.Actors.filter { case (key, _) => text.contains(" " + key + " ") }.map { case (_, label) => Term(label, 1.0) }
    Right(Map("countries" -> FacetValue.Terms(countries), "actors" -> FacetValue.Terms(actors)))

final class GazetteerGeoArea extends Analyzer:
  def name: String = "geo-area"
  def version: String = "gazetteer-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    val text: String = Gazetteer.normalized(input.title, input.body)
    val region: String = Gazetteer.Countries.find { case (name, _) => text.contains(" " + name + " ") } match
      case Some((_, code)) => Gazetteer.Regions.getOrElse(code, "Global")
      case None => "Global"
    Right(Map("geo-area" -> FacetValue.Text(region)))
