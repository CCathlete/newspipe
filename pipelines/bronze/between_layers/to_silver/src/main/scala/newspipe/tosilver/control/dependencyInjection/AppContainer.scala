package newspipe.tosilver.control.dependencyInjection

import newspipe.contract.RuntimeContext
import newspipe.tosilver.application.services.ToSilverService
import newspipe.tosilver.infrastructure.env.EnvConfig
import newspipe.tosilver.infrastructure.silver.{DeltaContentTableSink, DeltaIdentityGroupSource}
import org.apache.spark.sql.SparkSession

final class AppContainer(env: EnvConfig, context: RuntimeContext[SparkSession]):
  val spark: SparkSession = context.sessions.session()
  private val objectStoreConfigured: Unit =
    context.objectStore.configure(env.s3Endpoint, env.s3PathStyle, env.s3AccessKey, env.s3SecretKey)
  val pollMillis: Long = env.pollIntervalSeconds * 1000L
  val service: ToSilverService = new ToSilverService(
    new DeltaIdentityGroupSource(spark, env.groupPath),
    new DeltaContentTableSink(spark, env.contentPath)
  )

  def close(): Unit = ()
