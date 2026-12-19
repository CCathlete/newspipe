package newspipe.orchestration.cli

enum RunSelection:
  case Ingestion, Enrichment, All

  def pluginNames: List[String] = this match
    case RunSelection.Ingestion => List("ingestion")
    case RunSelection.Enrichment => List("enrichment")
    case RunSelection.All => List("ingestion", "enrichment")

object RunSelection:
  def parse(token: String): Either[String, RunSelection] = token match
    case "ingestion" => Right(RunSelection.Ingestion)
    case "enrichment" => Right(RunSelection.Enrichment)
    case "all" => Right(RunSelection.All)
    case other => Left("unknown run selection: " + other)
