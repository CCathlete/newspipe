package newspipe.enrichment.infrastructure.env

import com.typesafe.config.Config
import newspipe.enrichment.infrastructure.conf.ConfLoader

import java.nio.file.Paths

final case class EnvConfig(
    pollIntervalSeconds: Long,
    bronzePath: String,
    silverPath: String,
    silverContentPath: String,
    goldPath: String,
    s3Endpoint: String,
    s3PathStyle: Boolean,
    s3AccessKey: String,
    s3SecretKey: String,
    s3Bucket: String
)

object Env:
  private val PipelineFile = "enrichment.conf"

  def load(): Either[String, EnvConfig] =
    for
      loaded <- ConfLoader.load(PipelineFile, Paths.get("").toAbsolutePath)
      dot = DotEnv.discover(Paths.get("").toAbsolutePath)
    yield load(loaded.config.getConfig("newspipe"), dot)

  def load(cfg: Config): EnvConfig =
    load(cfg, DotEnv.discover(Paths.get("").toAbsolutePath))

  def load(cfg: Config, dot: DotEnv): EnvConfig =
    def pick(key: String, fallback: => String): String =
      sys.env.get(key).orElse(dot.get(key)).getOrElse(fallback)
    def pickLong(key: String, fallback: => Long): Long =
      sys.env.get(key).map(_.toLong).orElse(dot.get(key).map(_.toLong)).getOrElse(fallback)
    def pickBool(key: String, fallback: => Boolean): Boolean =
      sys.env.get(key).map(_.toBoolean).orElse(dot.get(key).map(_.toBoolean)).getOrElse(fallback)

    EnvConfig(
      pollIntervalSeconds = pickLong("NEWSPIPE_POLL_INTERVAL_SECONDS", cfg.getLong("poll-interval-seconds")),
      bronzePath = pick("NEWSPIPE_BRONZE_PATH", cfg.getString("bronze.path")),
      silverPath = pick("NEWSPIPE_SILVER_PATH", cfg.getString("silver.path")),
      silverContentPath = pick("NEWSPIPE_SILVER_CONTENT_PATH", if cfg.hasPath("silver.content-path") then cfg.getString("silver.content-path") else "s3a://lakehouse/silver/content"),
      goldPath = pick("NEWSPIPE_GOLD_PATH", cfg.getString("gold.path")),
      s3Endpoint = pick("NEWSPIPE_S3_ENDPOINT", cfg.getString("s3.endpoint")),
      s3PathStyle = pickBool("NEWSPIPE_S3_PATH_STYLE", cfg.getBoolean("s3.path-style-access")),
      s3AccessKey = pick("NEWSPIPE_S3_ACCESS_KEY", cfg.getString("s3.access-key")),
      s3SecretKey = pick("NEWSPIPE_S3_SECRET_KEY", cfg.getString("s3.secret-key")),
      s3Bucket = pick("NEWSPIPE_BRONZE_BUCKET", cfg.getString("s3.bucket"))
    )
