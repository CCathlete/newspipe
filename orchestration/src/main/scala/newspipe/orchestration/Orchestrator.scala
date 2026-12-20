package newspipe.orchestration

import newspipe.contract.{LogLevel, PipelinePlugin, RuntimeContext, RuntimeSettings}
import newspipe.logger.{ConsoleRenderer, EventStore, LoggerProbe, LoggerServer, RendererConfig, StatusTicker, Terminal}
import newspipe.queue.InProcessQueue
import newspipe.runtime.spark.{SparkRuntime, SparkRuntimeConfig}
import org.apache.spark.sql.SparkSession

import java.nio.file.Path
import java.util.concurrent.{CountDownLatch, ExecutorService, Executors, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean

final case class OrchestratorConfig(
    pluginNames: List[String],
    queueCapacity: Int,
    workerThreads: Int,
    sparkCores: Int,
    sparkDriverMemory: String,
    loggerPort: Int,
    logDatabase: Path,
    logBuffer: Int
)

final class Orchestrator(config: OrchestratorConfig, registry: PluginRegistry) extends AutoCloseable:
  private val stopping: AtomicBoolean = new AtomicBoolean(false)
  private val done: CountDownLatch = new CountDownLatch(config.pluginNames.size)
  private val queue: InProcessQueue[String] = InProcessQueue[String](config.queueCapacity)
  private val rendererConfig: RendererConfig = RendererConfig.detect(Terminal.console(Option(System.console())), sys.env)
  private val renderer: ConsoleRenderer = new ConsoleRenderer(rendererConfig, System.out)
  private val store: EventStore = new EventStore(config.logDatabase, config.logBuffer)
  private val server: LoggerServer = new LoggerServer(config.loggerPort, store, event => renderer.render(event))
  private val probe: LoggerProbe = LoggerProbe.grpc(server.port, config.logBuffer, System.err)
  private val sparkRuntime: SparkRuntime = SparkRuntime(SparkRuntimeConfig.bounded(config.sparkCores, config.sparkDriverMemory))
  private val workers: ExecutorService = Executors.newFixedThreadPool(config.workerThreads)

  private def statusLine: String =
    "queue=" + queue.size + " dropped=" + probe.dropped + " plugins=" + config.pluginNames.mkString(",")

  private val ticker: Option[StatusTicker] =
    StatusTicker.from(rendererConfig, renderer, () => statusLine)

  private val plugins: List[PipelinePlugin[SparkSession]] =
    registry.selected(config.pluginNames) match
      case Right(selected) => selected
      case Left(error) => throw new IllegalArgumentException(error)

  val context: RuntimeContext[SparkSession] =
    RuntimeContext(queue, sparkRuntime, sparkRuntime, probe, RuntimeSettings(Map.empty[String, String]), () => stopping.get())

  def start(): Unit =
    ticker.foreach(_.start())
    probe.emit("orchestrator", LogLevel.Info, "starting plugins: " + config.pluginNames.mkString(", "))
    plugins.foreach { plugin =>
      workers.submit(new Runnable {
        def run(): Unit =
          try plugin.run(context)
          catch case error: Throwable => probe.emit(plugin.name, LogLevel.Error, "plugin failed: " + error.getClass.getName + ": " + Option(error.getMessage).getOrElse(""))
          finally
            plugin.stop()
            done.countDown()
      })
    }

  def await(): Unit = done.await()

  def stop(): Unit =
    if stopping.compareAndSet(false, true) then
      probe.emit("orchestrator", LogLevel.Info, "stopping")
      plugins.foreach(_.stop())
      workers.shutdownNow()
      workers.awaitTermination(10L, TimeUnit.SECONDS)
      probe.close()
      ticker.foreach(_.close())
      server.close()
      renderer.close()
      sparkRuntime.close()

  def close(): Unit = stop()
