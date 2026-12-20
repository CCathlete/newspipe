package newspipe.ingestion.control.dependencyInjection

import newspipe.ingestion.application.ports.{BronzeSink, FeedProbe, FeedValidator, RawPublisher, SourceManifestReader, ValidationResultStore}
import newspipe.ingestion.application.services.{IngestionService, ReadinessGate, ScanReport, SourceScanService}
import newspipe.contract.RuntimeContext
import newspipe.ingestion.infrastructure.bronze.{ContentFileSink, HttpObjectStoreReadinessProbe}
import newspipe.ingestion.infrastructure.env.EnvConfig
import newspipe.ingestion.infrastructure.rss.{RomeRssClient, ValidatedRssSource}
import newspipe.ingestion.infrastructure.source.{JavaHttpFeedProbe, JsonSourceManifestReader, JsonValidationResultStore, RomeFeedValidator}
import org.apache.spark.sql.SparkSession

import java.time.Duration
import scala.concurrent.duration.*

final class AppContainer(env: EnvConfig, context: RuntimeContext[SparkSession]):
  val spark: SparkSession = context.sessions.session()
  private val objectStoreConfigured: Unit =
    context.objectStore.configure(env.s3Endpoint, env.s3PathStyle, env.s3AccessKey, env.s3SecretKey)
  val pollMillis: Long = env.pollIntervalSeconds * 1000L
  val rss: RomeRssClient = new RomeRssClient(env.feeds)
  val sink: BronzeSink = new ContentFileSink(spark, env.contentPath, env.pointerPath)
  val raw: RawPublisher = new newspipe.ingestion.infrastructure.messagequeue.QueueRawPublisher(context.queue, 250.millis)
  val readiness: ReadinessGate = new ReadinessGate(
    List(new HttpObjectStoreReadinessProbe(env.s3Endpoint, env.s3Bucket, 3000)),
    maxWait = 60.seconds,
    interval = 2.seconds,
    sleep = duration => Thread.sleep(duration.toMillis)
  )
  val manifestReader: SourceManifestReader = new JsonSourceManifestReader
  val feedProbe: FeedProbe = new JavaHttpFeedProbe(Duration.ofSeconds(env.probeTimeoutSeconds))
  val feedValidator: FeedValidator = new RomeFeedValidator
  val resultStore: ValidationResultStore = new JsonValidationResultStore(env.validationStorePath)
  val scanner: SourceScanService = new SourceScanService(
    manifestReader, feedProbe, feedValidator, resultStore,
    env.sourceManifestPath, env.scanWorkers, env.reprobeSources
  )

  def scan(): Either[String, ScanReport] = scanner.runOnce()

  def validatedService(usableUrls: List[String]): IngestionService =
    new IngestionService(new ValidatedRssSource(usableUrls), sink, raw)

  def close(): Unit = scanner.close()
