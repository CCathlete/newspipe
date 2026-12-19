package newspipe.orchestration

import newspipe.orchestration.cli.RunSelection

import java.nio.file.{Path, Paths}

object RunMode:
  def boot(selection: RunSelection): Unit =
    val names: List[String] = selection.pluginNames
    val database: Path = Paths.get("target", "logs", "newspipe-events.db")
    val config: OrchestratorConfig = OrchestratorConfig(
      pluginNames = names,
      queueCapacity = 1024,
      workerThreads = names.size,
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
