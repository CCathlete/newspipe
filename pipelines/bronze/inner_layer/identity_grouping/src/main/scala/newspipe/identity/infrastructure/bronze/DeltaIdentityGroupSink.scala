package newspipe.identity.infrastructure.bronze

import io.delta.tables.DeltaTable
import newspipe.identity.application.ports.IdentityGroupSink
import newspipe.identity.domain.models.IdentityGroup
import org.apache.spark.sql.{Row, SparkSession}
import org.apache.spark.sql.types.*

import scala.util.Try

final class DeltaIdentityGroupSink(spark: SparkSession, path: String) extends IdentityGroupSink:
  def merge(groups: List[IdentityGroup]): Either[String, Int] =
    if groups.isEmpty then Right(0)
    else Try {
      val rows: List[Row] = groups.map(group => Row(group.contentHash, group.contentLength, group.representative, group.members))
      val schema: StructType = StructType(Array(
        StructField("content_hash", StringType, nullable = false),
        StructField("content_length", LongType, nullable = false),
        StructField("representative", StringType, nullable = false),
        StructField("members", ArrayType(StringType, containsNull = false), nullable = false)
      ))
      val updates = spark.createDataFrame(spark.sparkContext.parallelize(rows), schema)
      if !DeltaTable.isDeltaTable(spark, path) then updates.write.format("delta").mode("append").save(path)
      else
        updates.createOrReplaceTempView("identity_group_updates")
        spark.sql(
          "MERGE INTO delta.`" + path + "` AS groups USING identity_group_updates AS updates ON groups.content_hash = updates.content_hash " +
            "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *"
        ).count()
      groups.size
    }.toEither.left.map(error => path + ": " + error.getMessage)
