package newspipe.enrichment

import newspipe.enrichment.infrastructure.silver.SilverContentReplay
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.{IntegerType, LongType, StringType, StructField, StructType}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

final class SilverContentReplaySpec extends AnyFunSuite with BeforeAndAfterAll:
  private var spark: SparkSession = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    spark = SparkSession.builder()
      .appName("newspipe-silver-replay-test")
      .master("local[2]")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

  override def afterAll(): Unit = spark.stop()

  test("reads representative content from the silver content table"):
    val root: Path = Files.createTempDirectory("silver-replay")
    val blob: Path = root.resolve("item.json")
    Files.writeString(blob, "{\"guid\":\"g1\",\"feedUrl\":\"https://feed/x\",\"title\":\"T\",\"link\":\"https://a/1\",\"publishedAt\":null,\"description\":\"Body\"}")
    val contentPath: String = root.resolve("content").toString
    val session: SparkSession = spark
    val schema: StructType = StructType(Seq(
      StructField("content_id", StringType),
      StructField("pointer", StringType),
      StructField("content_length", LongType),
      StructField("member_count", IntegerType)
    ))
    val rows: Seq[Row] = Seq(Row("sha-1", blob.toUri.toString, 4L, 1))
    session.createDataFrame(session.sparkContext.parallelize(rows), schema).write.format("delta").mode("append").save(contentPath)
    val items = new SilverContentReplay(spark, contentPath, new RecordingProbe).load()
    assert(items.map(_.guid) == List("g1"))
    assert(items.head.description == "Body")

  test("a missing content table is reported and yields no items"):
    val probe: RecordingProbe = new RecordingProbe
    val missing: String = Files.createTempDirectory("silver-missing").resolve("absent").toString
    assert(new SilverContentReplay(spark, missing, probe).load() == Nil)
    assert(probe.events.exists { case (origin, level, message) => origin == "enrichment" && level == newspipe.contract.LogLevel.Warn && message.contains("silver content replay failed") })
