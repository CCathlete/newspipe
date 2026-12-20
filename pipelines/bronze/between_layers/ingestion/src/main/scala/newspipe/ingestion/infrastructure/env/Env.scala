package newspipe.ingestion.infrastructure.env

import com.typesafe.config.Config
import newspipe.ingestion.infrastructure.conf.ConfLoader

import java.nio.file.{Path, Paths}
import scala.jdk.CollectionConverters.*

final case class EnvConfig(
    feeds: List[String],
    pollIntervalSeconds: Long,
    bronzePath: String,
    contentPath: String,
    pointerPath: String,
    s3Endpoint: String,
    s3PathStyle: Boolean,
    s3AccessKey: String,
    s3SecretKey: String,
    s3Bucket: String,
    sourceManifestPath: String,
    validationStorePath: String,
    probeTimeoutSeconds: Long,
    scanWorkers: Int,
    reprobeSources: Boolean
)

object Env:
  private val PipelineFile = "ingestion.conf"

  def load(): Either[String, EnvConfig] =
    ConfLoader.load(PipelineFile, Paths.get("").toAbsolutePath).map: loaded =>
      val dot: DotEnv = DotEnv.discover(Paths.get("").toAbsolutePath)
      load(loaded.config.getConfig("newspipe"), dot, Some(loaded.directory.getParent))

  def load(cfg: Config): EnvConfig =
    load(cfg, DotEnv.discover(Paths.get("").toAbsolutePath))

  def load(cfg: Config, dot: DotEnv): EnvConfig =
    load(cfg, dot, None)

  def load(cfg: Config, dot: DotEnv, root: Option[Path]): EnvConfig =
    def pick(key: String, fallback: => String): String =
      sys.env.get(key).orElse(dot.get(key)).getOrElse(fallback)
    def pickLong(key: String, fallback: => Long): Long =
      sys.env.get(key).map(_.toLong).orElse(dot.get(key).map(_.toLong)).getOrElse(fallback)
    def pickBool(key: String, fallback: => Boolean): Boolean =
      sys.env.get(key).map(_.toBoolean).orElse(dot.get(key).map(_.toBoolean)).getOrElse(fallback)
    def resolve(path: String): String =
      val candidate: Path = Paths.get(path)
      root match
        case Some(base) if !candidate.isAbsolute => base.resolve(candidate).normalize().toString
        case _ => path

    EnvConfig(
      feeds = pick("NEWSPIPE_FEEDS", cfg.getStringList("feeds").asScala.mkString(","))
        .split(",").toList.map(_.trim).filter(_.nonEmpty),
      pollIntervalSeconds = pickLong("NEWSPIPE_POLL_INTERVAL_SECONDS", cfg.getLong("poll-interval-seconds")),
      bronzePath = pick("NEWSPIPE_BRONZE_PATH", cfg.getString("bronze.path")),
      contentPath = pick("NEWSPIPE_CONTENT_PATH", if cfg.hasPath("bronze.content-path") then cfg.getString("bronze.content-path") else "s3a://lakehouse/bronze/content"),
      pointerPath = pick("NEWSPIPE_POINTER_PATH", if cfg.hasPath("bronze.pointer-path") then cfg.getString("bronze.pointer-path") else "s3a://lakehouse/bronze/pointers"),
      s3Endpoint = pick("NEWSPIPE_S3_ENDPOINT", cfg.getString("s3.endpoint")),
      s3PathStyle = pickBool("NEWSPIPE_S3_PATH_STYLE", cfg.getBoolean("s3.path-style-access")),
      s3AccessKey = pick("NEWSPIPE_S3_ACCESS_KEY", cfg.getString("s3.access-key")),
      s3SecretKey = pick("NEWSPIPE_S3_SECRET_KEY", cfg.getString("s3.secret-key")),
      s3Bucket = pick("NEWSPIPE_BRONZE_BUCKET", cfg.getString("s3.bucket")),
      sourceManifestPath = resolve(pick("NEWSPIPE_SOURCE_MANIFEST_PATH",
        if cfg.hasPath("source-scan.manifest-path") then cfg.getString("source-scan.manifest-path") else "conf/sources.json")),
      validationStorePath = resolve(pick("NEWSPIPE_VALIDATION_STORE_PATH",
        if cfg.hasPath("source-scan.results-path") then cfg.getString("source-scan.results-path") else "target/source-validation/source-validation.json")),
      probeTimeoutSeconds = pickLong("NEWSPIPE_PROBE_TIMEOUT_SECONDS",
        if cfg.hasPath("source-scan.probe-timeout-seconds") then cfg.getLong("source-scan.probe-timeout-seconds") else 10L),
      scanWorkers = pickLong("NEWSPIPE_SCAN_WORKERS",
        if cfg.hasPath("source-scan.workers") then cfg.getLong("source-scan.workers") else 8L).toInt,
      reprobeSources = pickBool("NEWSPIPE_REPROBE_SOURCES",
        if cfg.hasPath("source-scan.reprobe") then cfg.getBoolean("source-scan.reprobe") else false)
    )
