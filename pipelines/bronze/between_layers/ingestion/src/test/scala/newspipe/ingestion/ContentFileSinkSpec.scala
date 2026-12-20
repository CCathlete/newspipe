package newspipe.ingestion

import newspipe.ingestion.domain.models.{BronzeUnit, Enrichment, RssItem}
import newspipe.ingestion.domain.valueObjects.{GeoArea, Urgency}
import newspipe.ingestion.infrastructure.bronze.ContentFileSink
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.net.URI
import java.nio.file.{Files, Paths}
import java.time.Instant

final class ContentFileSinkSpec extends AnyFunSuite with BeforeAndAfterAll:
  private var spark: SparkSession = scala.compiletime.uninitialized

  override def beforeAll(): Unit =
    spark = SparkSession.builder()
      .appName("newspipe-content-sink-test")
      .master("local[2]")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

  override def afterAll(): Unit = spark.stop()

  test("writes one content file and one pointer row per unit"):
    val now: Instant = Instant.parse("2026-12-20T00:00:00Z")
    val item: RssItem = RssItem("g1", "https://feed/x", "T", "https://a/1", None, "Body text")
    val enrichment: Enrichment = Enrichment("Sum.", List("Iran"), GeoArea("Middle East"), List("energy"), Nil, Urgency("high"), "en")
    val unit: BronzeUnit = BronzeUnit.fromRss(item, enrichment, now)
    val root: String = Files.createTempDirectory("content-sink").toString
    val sink: ContentFileSink = new ContentFileSink(spark, root + "/content", root + "/pointers")

    assert(sink.write(List(unit)) == 1)

    val pointers = spark.read.format("delta").load(root + "/pointers")
    assert(pointers.count() == 1L)
    val pointer: String = pointers.select("pointer").collect().head.getString(0)
    val content: String = new String(Files.readAllBytes(Paths.get(URI.create(pointer))), "UTF-8")
    assert(content.contains("\"guid\":\""))
    assert(content.contains("https://a/1"))
    assert(content.contains("Body text"))
