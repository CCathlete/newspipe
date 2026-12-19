package newspipe.control.dependencyInjection

import newspipe.application.ports.{Analyzer, BronzeMergeSink, GoldSink, LanguageDetector, RawConsumer, SilverSink, Summarizer}
import newspipe.application.services.{EnrichmentService, ReadinessGate}
import newspipe.contract.RuntimeContext
import newspipe.domain.models.RssItem
import newspipe.infrastructure.analyzers.{GazetteerEntities, GazetteerGeoArea, KeywordTopics, LeadSummary, LexiconSentiment, LinguaLanguageDetector, RuleUrgency, SimHashFingerprint}
import newspipe.infrastructure.bronze.{BronzeReplaySource, DeltaEnrichmentSink, HttpObjectStoreReadinessProbe}
import newspipe.infrastructure.env.EnvConfig
import newspipe.infrastructure.gold.DeltaGoldSink
import newspipe.infrastructure.queue.{QueueRawConsumer, ReplayingRawConsumer}
import newspipe.infrastructure.silver.DeltaSilverSink
import newspipe.runtime.spark.S3AConfiguration
import org.apache.spark.sql.SparkSession

import scala.concurrent.duration.*

final class AppContainer(env: EnvConfig, context: RuntimeContext[SparkSession]):
  val spark: SparkSession = context.sessions.session()
  private val objectStoreConfigured: Unit =
    S3AConfiguration(spark.sparkContext.hadoopConfiguration, env.s3Endpoint, env.s3PathStyle, env.s3AccessKey, env.s3SecretKey)
  val pollMillis: Long = env.pollIntervalSeconds * 1000L
  val replay: List[RssItem] = new BronzeReplaySource(spark, env.bronzePath).load()
  val consumer: RawConsumer = new ReplayingRawConsumer(new QueueRawConsumer(context.queue, 20), replay)
  val detector: LanguageDetector = new LinguaLanguageDetector
  val summarizer: Summarizer = new LeadSummary()
  val analyzers: List[Analyzer] = List(
    new KeywordTopics(),
    new LexiconSentiment(),
    new RuleUrgency(),
    new GazetteerEntities(),
    new GazetteerGeoArea(),
    new SimHashFingerprint()
  )
  val bronze: BronzeMergeSink = new DeltaEnrichmentSink(spark, env.bronzePath)
  val silver: SilverSink = new DeltaSilverSink(spark, env.silverPath)
  val gold: GoldSink = new DeltaGoldSink(spark, env.silverPath, env.goldPath)
  val service: EnrichmentService = new EnrichmentService(consumer, detector, analyzers, summarizer, bronze, silver, gold, context.probe)
  val readiness: ReadinessGate = new ReadinessGate(
    List(new HttpObjectStoreReadinessProbe(env.s3Endpoint, env.s3Bucket, 3000)),
    maxWait = 60.seconds,
    interval = 2.seconds,
    sleep = duration => Thread.sleep(duration.toMillis)
  )

  def close(): Unit = ()
