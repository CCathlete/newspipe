package newspipe.tosilver.infrastructure.env

final case class EnvConfig(
    groupPath: String,
    contentPath: String,
    pollIntervalSeconds: Long,
    s3Endpoint: String,
    s3PathStyle: Boolean,
    s3AccessKey: String,
    s3SecretKey: String
)

object Env:
  def load(): EnvConfig =
    EnvConfig(
      groupPath = sys.env.getOrElse("NEWSPIPE_IDENTITY_GROUP_PATH", "s3a://lakehouse/bronze/identity_groups"),
      contentPath = sys.env.getOrElse("NEWSPIPE_CONTENT_TABLE_PATH", "s3a://lakehouse/silver/content"),
      pollIntervalSeconds = sys.env.getOrElse("NEWSPIPE_POLL_INTERVAL_SECONDS", "60").toLong,
      s3Endpoint = sys.env.getOrElse("NEWSPIPE_S3_ENDPOINT", "http://localhost:9000"),
      s3PathStyle = sys.env.getOrElse("NEWSPIPE_S3_PATH_STYLE", "true").toBoolean,
      s3AccessKey = sys.env.getOrElse("NEWSPIPE_S3_ACCESS_KEY", "minioadmin"),
      s3SecretKey = sys.env.getOrElse("NEWSPIPE_S3_SECRET_KEY", "minioadminpassword")
    )
