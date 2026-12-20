package newspipe.identity.infrastructure.bronze

import io.delta.tables.DeltaTable
import newspipe.identity.application.ports.PointerSource
import newspipe.identity.domain.models.PointerRow
import org.apache.spark.sql.SparkSession

import scala.util.Try

final class DeltaPointerSource(spark: SparkSession, path: String) extends PointerSource:
  def pending(): Either[String, List[PointerRow]] =
    Try {
      if !DeltaTable.isDeltaTable(spark, path) then Nil
      else
        spark.read.format("delta").load(path).select("pointer", "feed_url").distinct().collect().toList
          .map(row => PointerRow(row.getString(0), row.getString(1)))
    }.toEither.left.map(error => path + ": " + error.getMessage)
