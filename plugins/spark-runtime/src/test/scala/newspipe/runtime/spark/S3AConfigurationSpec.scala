package newspipe.runtime.spark

import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite

final class S3AConfigurationSpec extends AnyFunSuite:
  test("entries carry endpoint, path style and credentials"):
    val entries: Map[String, String] =
      S3AConfiguration.entries("http://localhost:9000", true, "minioadmin", "minioadminpassword")
    assert(entries("fs.s3a.endpoint") == "http://localhost:9000")
    assert(entries("fs.s3a.path.style.access") == "true")
    assert(entries("fs.s3a.access.key") == "minioadmin")
    assert(entries("fs.s3a.secret.key") == "minioadminpassword")
    assert(entries("fs.s3a.aws.credentials.provider") == "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")

  test("apply writes every entry into a hadoop configuration"):
    val hadoop: Configuration = new Configuration(false)
    S3AConfiguration(hadoop, "http://localhost:9000", true, "minioadmin", "minioadminpassword")
    assert(hadoop.get("fs.s3a.endpoint") == "http://localhost:9000")
    assert(hadoop.get("fs.s3a.access.key") == "minioadmin")
