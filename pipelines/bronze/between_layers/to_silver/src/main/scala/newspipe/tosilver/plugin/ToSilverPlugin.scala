package newspipe.tosilver.plugin

import newspipe.contract.{LogLevel, PipelinePlugin, RuntimeContext}
import newspipe.tosilver.control.dependencyInjection.AppContainer
import newspipe.tosilver.infrastructure.env.{Env, EnvConfig}
import org.apache.spark.sql.SparkSession

final class ToSilverPlugin extends PipelinePlugin[SparkSession]:
  private var container: Option[AppContainer] = None

  def name: String = "to-silver"

  def run(context: RuntimeContext[SparkSession]): Unit =
    val env: EnvConfig = Env.load()
    val app: AppContainer = new AppContainer(env, context)
    container = Some(app)
    while !context.stopping() do
      app.service.runOnce() match
        case Right(count) =>
          context.metrics.pending(name, 0L)
          context.metrics.ok(name, count.toLong)
          context.probe.emit(name, LogLevel.Info, "published " + count + " content rows")
        case Left(error) => context.probe.emit(name, LogLevel.Warn, "publication failed: " + error)
      Thread.sleep(Math.max(1L, app.pollMillis))

  def stop(): Unit = container.foreach(_.close())
