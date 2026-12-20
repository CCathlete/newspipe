package newspipe.orchestration

import newspipe.contract.{PipelinePlugin, RuntimeContext}
import org.apache.spark.sql.SparkSession
import org.scalatest.funsuite.AnyFunSuite

final class PluginRegistrySpec extends AnyFunSuite:
  private final class StubPlugin(val name: String) extends PipelinePlugin[SparkSession]:
    var runs: Int = 0
    def run(context: RuntimeContext[SparkSession]): Unit = runs += 1
    def stop(): Unit = ()

  test("the default registry names both pipelines"):
    assert(PluginRegistry.default.names == List("ingestion", "enrichment", "identity-grouping", "to-silver"))

  test("selection preserves order and rejects an unknown plugin"):
    val registry: PluginRegistry = new PluginRegistry(List(
      RegisteredPlugin("ingestion", () => new StubPlugin("ingestion")),
      RegisteredPlugin("enrichment", () => new StubPlugin("enrichment"))
    ))
    assert(registry.selected(List("enrichment", "ingestion")).map(_.map(_.name)) == Right(List("enrichment", "ingestion")))
    assert(registry.selected(List("missing")).isLeft)
