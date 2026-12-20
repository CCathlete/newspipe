package newspipe.enrichment.infrastructure.analyzers

import newspipe.enrichment.application.ports.{AnalysisInput, Analyzer, Summarizer}
import newspipe.enrichment.domain.models.{FacetValue, Term}

object Text:
  val Stopwords: Set[String] = Set(
    "the", "a", "an", "and", "or", "of", "to", "in", "on", "for", "with", "is", "are", "was", "were",
    "from", "by", "at", "as", "that", "this", "it", "be", "has", "have", "had", "not", "but", "its",
    "their", "they", "we", "you", "he", "she", "der", "die", "das", "und", "les", "des", "los", "las"
  )

  def tokens(text: String): List[String] =
    text.toLowerCase.split("[^\\p{L}\\p{N}]+").toList.filter(token => token.length > 2 && !Stopwords.contains(token))

  def sentences(text: String): List[String] =
    text.split("(?<=[.!?])\\s+").toList.map(_.trim).filter(_.nonEmpty)

final class LeadSummary(maxSentences: Int = 3) extends Summarizer:
  def name: String = "summary"
  def version: String = "lead-textrank-1"

  def summarize(title: String, body: String): Either[String, String] =
    val sentences: List[String] = Text.sentences(body)
    if sentences.isEmpty then Right(title.trim)
    else
      val frequencies: Map[String, Double] =
        Text.tokens(body).groupBy(identity).view.mapValues(_.size.toDouble).toMap
      val ranked: List[(Double, Int, String)] = sentences.zipWithIndex.map { case (sentence, index) =>
        val words: List[String] = Text.tokens(sentence)
        val base: Double = words.map(word => frequencies.getOrElse(word, 0.0)).sum
        val score: Double = if words.isEmpty then 0.0 else base / words.size.toDouble
        (score / (1.0 + index.toDouble * 0.05), index, sentence)
      }
      Right(ranked.sortBy { case (score, index, _) => (-score, index) }.take(maxSentences).sortBy(_._2).map(_._3).mkString(" "))

final class KeywordTopics(limit: Int = 5) extends Analyzer:
  def name: String = "topics"
  def version: String = "tf-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    val counts: Map[String, Int] = Text.tokens(input.title + " " + input.body).groupBy(identity).view.mapValues(_.size).toMap
    val total: Double = counts.values.sum.toDouble
    val terms: List[Term] =
      if total == 0.0 then Nil
      else counts.toList.sortBy { case (label, count) => (-count, label) }.take(limit).map { case (label, count) => Term(label, count / total) }
    Right(Map("topics" -> FacetValue.Terms(terms)))

final class LexiconSentiment extends Analyzer:
  private val Positive: Set[String] = Set("gain", "growth", "agreement", "support", "success", "safe", "recovery", "rise", "win", "peace")
  private val Negative: Set[String] = Set("loss", "fall", "attack", "crisis", "death", "war", "risk", "decline", "flood", "quake")

  def name: String = "sentiment"
  def version: String = "lexicon-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    val words: List[String] = Text.tokens(input.body)
    val positive: Int = words.count(Positive.contains)
    val negative: Int = words.count(Negative.contains)
    val raw: Double = if words.isEmpty then 0.0 else (positive - negative).toDouble / words.size.toDouble
    val score: Double = BigDecimal(raw).setScale(4, BigDecimal.RoundingMode.HALF_UP).toDouble
    val label: String = if score > 0.005 then "positive" else if score < -0.005 then "negative" else "neutral"
    Right(Map("sentiment" -> FacetValue.Text(label), "sentiment-score" -> FacetValue.Number(score)))

final class RuleUrgency extends Analyzer:
  private val High: Set[String] = Set("war", "attack", "earthquake", "emergency", "killed", "crisis", "evacuation", "outbreak")
  private val Medium: Set[String] = Set("protest", "strike", "warning", "delay", "flood", "election")

  def name: String = "urgency"
  def version: String = "rules-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    val words: Set[String] = Text.tokens(input.title + " " + input.body).toSet
    val level: String =
      if words.exists(High.contains) then "high"
      else if words.exists(Medium.contains) then "medium"
      else "low"
    Right(Map("urgency" -> FacetValue.Text(level)))

final class SimHashFingerprint extends Analyzer:
  def name: String = "simhash"
  def version: String = "simhash-1"

  def analyze(input: AnalysisInput): Either[String, Map[String, FacetValue]] =
    Right(Map("simhash" -> FacetValue.Text(SimHash.fingerprint(Text.tokens(input.title + " " + input.body)))))

object SimHash:
  def fingerprint(tokens: List[String]): String =
    if tokens.isEmpty then "0000000000000000"
    else
      val vector: Array[Int] = Array.fill[Int](64)(0)
      tokens.foreach { token =>
        val hash: Long = stableHash(token)
        var bit: Int = 0
        while bit < 64 do
          if ((hash >>> bit) & 1L) == 1L then vector(bit) += 1 else vector(bit) -= 1
          bit += 1
      }
      var result: Long = 0L
      var bit: Int = 0
      while bit < 64 do
        if vector(bit) > 0 then result |= (1L << bit)
        bit += 1
      f"$result%016x"

  private def stableHash(token: String): Long =
    var hash: Long = 1125899906842597L
    token.foreach(character => hash = 31L * hash + character.toLong)
    hash
