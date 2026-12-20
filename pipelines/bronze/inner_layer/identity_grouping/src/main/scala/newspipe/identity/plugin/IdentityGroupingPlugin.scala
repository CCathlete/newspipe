package newspipe.identity.plugin

import newspipe.contract.{LogLevel, PipelinePlugin, RuntimeContext}
import newspipe.identity.control.dependencyInjection.AppContainer
import newspipe.identity.infrastructure.env.{Env, EnvConfig}
import org.apache.spark.sql.SparkSession

final class IdentityGroupingPlugin extends PipelinePlugin[SparkSession]:
  private var container: Option[AppContainer] = None

  def name: String = "identity-grouping"

  def run(context: RuntimeContext[SparkSession]): Unit =
    val env: EnvConfig = Env.load()
    val app: AppContainer = new AppContainer(env, context)
    container = Some(app)
    while !context.stopping() do
      app.service.runOnce() match
        case Right(count) =>
          context.metrics.pending(name, 0L)
          context.metrics.ok(name, count.toLong)
          context.probe.emit(name, LogLevel.Info, "grouped " + count + " identity groups")
        case Left(error) => context.probe.emit(name, LogLevel.Warn, "grouping failed: " + error)
      Thread.sleep(Math.max(1L, app.pollMillis))

  def stop(): Unit = container.foreach(_.close())
