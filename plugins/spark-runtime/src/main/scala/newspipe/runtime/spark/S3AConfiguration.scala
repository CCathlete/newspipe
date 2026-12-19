package newspipe.runtime.spark

import org.apache.hadoop.conf.Configuration

object S3AConfiguration:
  private val Provider: String = "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"

  def entries(endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Map[String, String] =
    Map(
      "fs.s3a.endpoint" -> endpoint,
      "fs.s3a.path.style.access" -> pathStyle.toString,
      "fs.s3a.access.key" -> accessKey,
      "fs.s3a.secret.key" -> secretKey,
      "fs.s3a.aws.credentials.provider" -> Provider
    )

  def apply(hadoop: Configuration, endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Unit =
    entries(endpoint, pathStyle, accessKey, secretKey).foreach { case (key, value) => hadoop.set(key, value) }
