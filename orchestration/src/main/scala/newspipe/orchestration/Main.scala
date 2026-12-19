package newspipe.orchestration

import java.nio.file.{Path, Paths}

object Main:
  def main(args: Array[String]): Unit =
    val selection: List[String] = if args.isEmpty then List("ingestion", "enrichment") else args.toList
    val database: Path = Paths.get("target", "logs", "newspipe-events.db")
    val config: OrchestratorConfig = OrchestratorConfig(
      pluginNames = selection,
      queueCapacity = 1024,
      workerThreads = selection.size,
      sparkCores = 4,
      sparkDriverMemory = "2g",
      loggerPort = 50051,
      logDatabase = database,
      logBuffer = 4096
    )
    val orchestrator: Orchestrator = new Orchestrator(config, PluginRegistry.default)
    Runtime.getRuntime.addShutdownHook(new Thread(() => orchestrator.stop()))
    orchestrator.start()
    orchestrator.await()
