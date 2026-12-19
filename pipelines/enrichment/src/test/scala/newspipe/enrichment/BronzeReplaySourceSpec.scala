package newspipe.enrichment

import newspipe.contract.LogLevel
import newspipe.enrichment.infrastructure.bronze.BronzeReplaySource
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files

final class BronzeReplaySourceSpec extends AnyFunSuite with BeforeAndAfterAll:
  private var spark: SparkSession = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    spark = SparkSession.builder()
      .appName("newspipe-bronze-replay-test")
      .master("local[2]")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

  override def afterAll(): Unit = spark.stop()

  test("a failed replay is reported through the probe and yields no items"):
    val probe: RecordingProbe = new RecordingProbe
    val missing: String = Files.createTempDirectory("bronze-missing").resolve("absent").toString
    val source: BronzeReplaySource = new BronzeReplaySource(spark, missing, probe)
    assert(source.load() == Nil)
    val reported: Boolean = probe.events.exists { case (origin, level, message) =>
      origin == "enrichment" && level == LogLevel.Warn && message.contains("bronze replay failed") && message.contains(missing)
    }
    assert(reported)
