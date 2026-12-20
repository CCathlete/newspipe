package newspipe.orchestration.cli

import org.scalatest.funsuite.AnyFunSuite

final class FlowSpec extends AnyFunSuite:
  test("the ingestion flow runs the three bronze pipelines in order"):
    assert(RunSelection.Ingestion.pluginNames == List("ingestion", "identity-grouping", "to-silver"))

  test("the enrichment flow is a single pipeline today and stays a flow"):
    assert(RunSelection.Enrichment.pluginNames == List("enrichment"))
    assert(RunSelection.Enrichment.flow.pipelines == List("enrichment"))

  test("run all starts each pipeline once in flow order"):
    assert(RunSelection.All.pluginNames == List("ingestion", "identity-grouping", "to-silver", "enrichment"))
    assert(RunSelection.All.pluginNames.distinct == RunSelection.All.pluginNames)
