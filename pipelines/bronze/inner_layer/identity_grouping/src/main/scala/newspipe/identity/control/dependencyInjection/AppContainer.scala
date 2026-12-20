package newspipe.identity.control.dependencyInjection

import newspipe.contract.RuntimeContext
import newspipe.identity.application.services.IdentityGroupingService
import newspipe.identity.infrastructure.bronze.{BlobContentReader, DeltaIdentityGroupSink, DeltaPointerSource}
import newspipe.identity.infrastructure.env.EnvConfig
import org.apache.spark.sql.SparkSession

final class AppContainer(env: EnvConfig, context: RuntimeContext[SparkSession]):
  val spark: SparkSession = context.sessions.session()
  private val objectStoreConfigured: Unit =
    context.objectStore.configure(env.s3Endpoint, env.s3PathStyle, env.s3AccessKey, env.s3SecretKey)
  val pollMillis: Long = env.pollIntervalSeconds * 1000L
  val service: IdentityGroupingService = new IdentityGroupingService(
    new DeltaPointerSource(spark, env.pointerPath),
    new BlobContentReader(spark.sparkContext.hadoopConfiguration),
    new DeltaIdentityGroupSink(spark, env.groupPath)
  )

  def close(): Unit = ()
