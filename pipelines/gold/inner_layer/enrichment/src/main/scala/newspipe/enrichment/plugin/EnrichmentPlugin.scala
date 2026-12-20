package newspipe.enrichment.plugin

import newspipe.enrichment.application.services.EnrichmentService
import newspipe.contract.{LogLevel, PipelinePlugin, RuntimeContext}
import newspipe.enrichment.control.dependencyInjection.AppContainer
import newspipe.enrichment.infrastructure.env.{Env, EnvConfig}
import org.apache.spark.sql.SparkSession

import java.time.Instant

final class EnrichmentPlugin extends PipelinePlugin[SparkSession]:
  private var container: Option[AppContainer] = None

  def name: String = "enrichment"

  def run(context: RuntimeContext[SparkSession]): Unit =
    val env: EnvConfig = Env.load() match
      case Right(loaded) => loaded
      case Left(error) => throw new IllegalStateException(error)
    val app: AppContainer = new AppContainer(env, context)
    container = Some(app)
    val report = app.readiness.await(Instant.now())
    if !report.ready then context.probe.emit(name, LogLevel.Error, "startup aborted, " + report.describe)
    else
      val service: EnrichmentService = app.service
      context.probe.emit(name, LogLevel.Info, "replayed " + app.replay.size + " unenriched bronze items")
      while !context.stopping() do
        try
          context.metrics.pending(name, context.queue.size.toLong)
          val polled = service.runOnce(Instant.now())
          context.metrics.ok(name, polled.merged.toLong)
          context.probe.emit(name, LogLevel.Info, "poll merged " + polled.merged + " enriched units (" + polled.enriched + " enriched, " + polled.failed + " failed)")
        catch case error: Exception => context.probe.emit(name, LogLevel.Error, "poll iteration failed: " + error.getMessage)
        Thread.sleep(Math.max(1L, app.pollMillis))

  def stop(): Unit = container.foreach(_.close())
