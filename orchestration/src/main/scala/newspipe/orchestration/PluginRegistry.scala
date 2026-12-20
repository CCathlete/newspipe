package newspipe.orchestration

import newspipe.contract.PipelinePlugin
import org.apache.spark.sql.SparkSession

type PluginFactory = () => PipelinePlugin[SparkSession]

final case class RegisteredPlugin(name: String, factory: PluginFactory)

final class PluginRegistry(entries: List[RegisteredPlugin]):
  def names: List[String] = entries.map(_.name)

  def size: Int = entries.size

  def create(name: String): Either[String, PipelinePlugin[SparkSession]] =
    entries.find(_.name == name) match
      case Some(entry) => Right(entry.factory())
      case None => Left("unknown plugin: " + name)

  def selected(names: List[String]): Either[String, List[PipelinePlugin[SparkSession]]] =
    names.foldLeft[Either[String, List[PipelinePlugin[SparkSession]]]](Right(Nil)) { (accumulated, name) =>
      for
        plugins <- accumulated
        plugin <- create(name)
      yield plugins :+ plugin
    }

object PluginRegistry:
  def default: PluginRegistry = new PluginRegistry(List(
    RegisteredPlugin("ingestion", () => new newspipe.ingestion.plugin.IngestionPlugin()),
    RegisteredPlugin("enrichment", () => new newspipe.enrichment.plugin.EnrichmentPlugin()),
    RegisteredPlugin("identity-grouping", () => new newspipe.identity.plugin.IdentityGroupingPlugin()),
    RegisteredPlugin("to-silver", () => new newspipe.tosilver.plugin.ToSilverPlugin())
  ))
