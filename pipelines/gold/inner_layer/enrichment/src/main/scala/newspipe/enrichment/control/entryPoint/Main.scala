package newspipe.enrichment.control.entryPoint

import newspipe.contract.{MapObjectStore, RuntimeContext, RuntimeSettings, SessionProvider, StageMetrics, StandaloneQueue, StderrProbe}
import newspipe.enrichment.plugin.EnrichmentPlugin
import org.apache.spark.sql.SparkSession

object Main:
  def main(args: Array[String]): Unit =
    val spark: SparkSession = SparkSession.builder().appName("newspipe-enrichment").master("local[2]").getOrCreate()
    val sessions: SessionProvider[SparkSession] = new SessionProvider[SparkSession]:
      def session(): SparkSession = spark
    val objectStore: MapObjectStore = new MapObjectStore((key, value) => spark.sparkContext.hadoopConfiguration.set(key, value))
    val context: RuntimeContext[SparkSession] = RuntimeContext(
      new StandaloneQueue[String](1024),
      sessions,
      objectStore,
      new StageMetrics,
      new StderrProbe,
      RuntimeSettings(Map.empty[String, String]),
      () => false
    )
    try new EnrichmentPlugin().run(context)
    finally spark.stop()
