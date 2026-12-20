package newspipe.orchestration.cli

final case class Flow(name: String, pipelines: List[String])

object Flow:
  val ingestion: Flow = Flow("ingestion", List("ingestion", "identity-grouping", "to-silver"))
  val enrichment: Flow = Flow("enrichment", List("enrichment"))
  val all: Flow = Flow("all", (ingestion.pipelines ++ enrichment.pipelines).distinct)
