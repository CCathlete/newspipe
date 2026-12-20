package newspipe.ingestion.plugin

import newspipe.ingestion.application.services.{IngestionService, ScanReport}
import newspipe.contract.{LogLevel, PipelinePlugin, RuntimeContext}
import newspipe.ingestion.control.dependencyInjection.AppContainer
import newspipe.ingestion.infrastructure.env.{Env, EnvConfig}
import org.apache.spark.sql.SparkSession

import java.time.Instant

final class IngestionPlugin extends PipelinePlugin[SparkSession]:
  private var container: Option[AppContainer] = None

  def name: String = "ingestion"

  def run(context: RuntimeContext[SparkSession]): Unit =
    val env: EnvConfig = Env.load() match
      case Right(loaded) => loaded
      case Left(error) => throw new IllegalStateException(error)
    val app: AppContainer = new AppContainer(env, context)
    container = Some(app)
    val report = app.readiness.await(Instant.now())
    if !report.ready then context.probe.emit(name, LogLevel.Error, "startup aborted, " + report.describe)
    else
      val scanReport: ScanReport = app.scan() match
        case Right(scanned) => scanned
        case Left(error) => throw new IllegalStateException("source scan failed: " + error)
      context.probe.emit(name, LogLevel.Info, "source scan: candidates=" + scanReport.candidates + " usable=" + scanReport.usable)
      val service: IngestionService = app.validatedService(scanReport.usableUrls)
      while !context.stopping() do
        try
          context.metrics.pending(name, 0L)
          val written: Int = service.runOnce(Instant.now())
          context.metrics.ok(name, written.toLong)
          context.probe.emit(name, LogLevel.Info, "poll wrote " + written + " bronze units")
        catch case error: Exception => context.probe.emit(name, LogLevel.Error, "poll iteration failed: " + error.getMessage)
        Thread.sleep(Math.max(1L, app.pollMillis))

  def stop(): Unit = container.foreach(_.close())
