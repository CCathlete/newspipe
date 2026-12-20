package newspipe.orchestration.cli

enum RunSelection:
  case Ingestion, Enrichment, All

  def flow: Flow = this match
    case RunSelection.Ingestion => Flow.ingestion
    case RunSelection.Enrichment => Flow.enrichment
    case RunSelection.All => Flow.all

  def pluginNames: List[String] = flow.pipelines

object RunSelection:
  def parse(token: String): Either[String, RunSelection] = token match
    case "ingestion" => Right(RunSelection.Ingestion)
    case "enrichment" => Right(RunSelection.Enrichment)
    case "all" => Right(RunSelection.All)
    case other => Left("unknown run selection: " + other)
