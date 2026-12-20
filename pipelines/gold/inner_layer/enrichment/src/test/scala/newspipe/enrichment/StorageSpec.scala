package newspipe.enrichment

import newspipe.enrichment.domain.models.*
import newspipe.enrichment.domain.valueObjects.Language
import newspipe.enrichment.infrastructure.bronze.DeltaEnrichmentSink
import newspipe.enrichment.infrastructure.gold.DeltaGoldSink
import newspipe.enrichment.infrastructure.silver.DeltaSilverSink
import org.apache.spark.sql.SparkSession
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Files
import java.time.Instant

final class StorageSpec extends AnyFunSuite with BeforeAndAfterAll:
  private var spark: SparkSession = scala.compiletime.uninitialized
  private val now: Instant = Instant.parse("2026-12-18T00:00:00Z")

  override def beforeAll(): Unit =
    spark = SparkSession.builder()
      .appName("newspipe-storage-test")
      .master("local[2]")
      .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
      .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
      .getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")

  override def afterAll(): Unit = spark.stop()

  private def unit(id: String): BronzeUnit =
    val enrichment: Enrichment = Enrichment(
      Language("en"),
      "Summary.",
      Map(
        "topics" -> FacetValue.Terms(List(Term("energy", 0.6))),
        "countries" -> FacetValue.Terms(List(Term("DE", 1.0))),
        "sentiment" -> FacetValue.Text("neutral")
      ),
      Map("topics" -> "tf-1"),
      now
    )
    BronzeUnit(id, "example.org", "https://example.org/rss", "https://example.org/" + id, "Title", None, now, enrichment)

  test("Bronze keeps JSON, Silver explodes rows and Gold counts by dimension without duplicates") {
    val root: String = Files.createTempDirectory("enrichment-lake").toString
    val bronzePath: String = root + "/bronze"
    val silverPath: String = root + "/silver"
    val goldPath: String = root + "/gold"
    val bronze: DeltaEnrichmentSink = new DeltaEnrichmentSink(spark, bronzePath)
    val silver: DeltaSilverSink = new DeltaSilverSink(spark, silverPath)
    val gold: DeltaGoldSink = new DeltaGoldSink(spark, silverPath, goldPath)
    val units: List[BronzeUnit] = List(unit("a"), unit("b"))

    assert(bronze.merge(units) == 2)
    assert(bronze.merge(units) == 2)
    val bronzeRows = spark.read.format("delta").load(bronzePath)
    assert(bronzeRows.count() == 2L)
    assert(bronzeRows.select("payload").collect().head.getString(0).contains("\"topics\""))

    assert(silver.normalize(units) > 0)
    assert(silver.normalize(units) > 0)
    val silverRows = spark.read.format("delta").load(silverPath)
    assert(silverRows.count() == silverRows.select("item_id", "attribute", "label").distinct().count())
    assert(silverRows.select("item_id").distinct().count() == 2L)

    assert(gold.aggregate(units) > 0)
    assert(gold.aggregate(units) > 0)
    val counters = spark.read.format("delta").load(goldPath)
    assert(counters.filter("dimension = 'language'").collect().head.getAs[Long]("total") == 2L)
    assert(counters.count() == counters.select("day", "dimension", "key").distinct().count())
  }
