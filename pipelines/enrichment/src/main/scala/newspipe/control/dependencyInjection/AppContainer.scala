package newspipe.control.dependencyInjection

import newspipe.application.ports.{Analyzer, BronzeMergeSink, GoldSink, LanguageDetector, SilverSink, Summarizer}
import newspipe.application.services.{EnrichmentService, ReadinessGate}
import newspipe.infrastructure.analyzers.{GazetteerEntities, GazetteerGeoArea, KeywordTopics, LeadSummary, LexiconSentiment, LinguaLanguageDetector, RuleUrgency, SimHashFingerprint}
import newspipe.infrastructure.bronze.{DeltaEnrichmentSink, HttpObjectStoreReadinessProbe}
import newspipe.infrastructure.env.EnvConfig
import newspipe.infrastructure.gold.DeltaGoldSink
import newspipe.infrastructure.kafka.{KafkaRawConsumer, TcpKafkaReadinessProbe}
import newspipe.infrastructure.silver.DeltaSilverSink
import org.apache.spark.sql.SparkSession

import scala.concurrent.duration.*

final class AppContainer(env: EnvConfig):
  val spark: SparkSession = SparkSession.builder()
    .appName("newspipe-enrichment")
    .master(env.sparkMaster)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.hadoop.fs.s3a.endpoint", env.s3Endpoint)
    .config("spark.hadoop.fs.s3a.path.style.access", env.s3PathStyle.toString)
    .config("spark.hadoop.fs.s3a.access.key", env.s3AccessKey)
    .config("spark.hadoop.fs.s3a.secret.key", env.s3SecretKey)
    .getOrCreate()

  val consumer: KafkaRawConsumer = new KafkaRawConsumer(env.kafkaBootstrap, env.rawTopic, env.groupId)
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
  val service: EnrichmentService = new EnrichmentService(consumer, detector, analyzers, summarizer, bronze, silver, gold)
  val readiness: ReadinessGate = new ReadinessGate(
    List(
      new TcpKafkaReadinessProbe(env.kafkaBootstrap, 3000),
      new HttpObjectStoreReadinessProbe(env.s3Endpoint, env.s3Bucket, 3000)
    ),
    maxWait = 60.seconds,
    interval = 2.seconds,
    sleep = duration => Thread.sleep(duration.toMillis)
  )

  def close(): Unit =
    consumer.close()
    spark.stop()
