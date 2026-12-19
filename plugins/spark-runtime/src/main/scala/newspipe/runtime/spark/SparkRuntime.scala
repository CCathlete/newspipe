package newspipe.runtime.spark

import newspipe.contract.{ObjectStoreConfigurator, SessionProvider}
import org.apache.spark.sql.SparkSession

final case class SparkRuntimeConfig(
    appName: String,
    master: String,
    driverMemory: String,
    shufflePartitions: Int,
    defaultParallelism: Int
)

object SparkRuntimeConfig:
  def bounded(cores: Int, driverMemory: String): SparkRuntimeConfig =
    val safeCores: Int = math.max(1, cores)
    SparkRuntimeConfig(
      appName = "newspipe-orchestration",
      master = "local[" + safeCores.toString + "]",
      driverMemory = driverMemory,
      shufflePartitions = safeCores * 2,
      defaultParallelism = safeCores
    )

final class SparkRuntime private (config: SparkRuntimeConfig) extends SessionProvider[SparkSession] with ObjectStoreConfigurator with AutoCloseable:
  private val spark: SparkSession =
    SparkSession.builder()
      .appName(config.appName)
      .master(config.master)
      .config("spark.driver.memory", config.driverMemory)
      .config("spark.sql.shuffle.partitions", config.shufflePartitions)
      .config("spark.default.parallelism", config.defaultParallelism)
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()

  def session(): SparkSession = spark

  def raw: SparkSession = spark

  def configure(endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Unit =
    S3AConfiguration(spark.sparkContext.hadoopConfiguration, endpoint, pathStyle, accessKey, secretKey)

  def close(): Unit = spark.stop()

object SparkRuntime:
  def apply(config: SparkRuntimeConfig): SparkRuntime = new SparkRuntime(config)
