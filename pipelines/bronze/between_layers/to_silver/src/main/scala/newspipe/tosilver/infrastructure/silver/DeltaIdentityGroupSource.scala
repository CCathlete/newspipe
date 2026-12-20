package newspipe.tosilver.infrastructure.silver

import io.delta.tables.DeltaTable
import newspipe.tosilver.application.ports.IdentityGroupSource
import newspipe.tosilver.domain.models.IdentityGroup
import org.apache.spark.sql.SparkSession

import scala.jdk.CollectionConverters.*
import scala.util.Try

final class DeltaIdentityGroupSource(spark: SparkSession, path: String) extends IdentityGroupSource:
  def groups(): Either[String, List[IdentityGroup]] =
    Try {
      if !DeltaTable.isDeltaTable(spark, path) then Nil
      else
        spark.read.format("delta").load(path).select("content_hash", "content_length", "representative", "members").collect().toList
          .map(row => IdentityGroup(row.getString(0), row.getLong(1), row.getString(2), row.getList[String](3).asScala.toList))
    }.toEither.left.map(error => path + ": " + error.getMessage)
