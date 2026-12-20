package newspipe.contract

import scala.concurrent.duration.FiniteDuration

enum LogLevel:
  case Debug, Info, Warn, Error

final case class Queued[A](token: Long, value: A)

trait Queue[A]:
  def publish(value: A, timeout: FiniteDuration): Boolean
  def poll(max: Int): List[Queued[A]]
  def commit(item: Queued[A]): Unit
  def size: Int

trait SessionProvider[S]:
  def session(): S

trait ObjectStoreConfigurator:
  def configure(endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Unit

trait LogProbe:
  def emit(source: String, level: LogLevel, message: String): Unit
  def dropped: Long
  def close(): Unit

final case class RuntimeSettings(values: Map[String, String]):
  def get(key: String): Option[String] = values.get(key)
  def getOrElse(key: String, fallback: String): String = values.getOrElse(key, fallback)
  def int(key: String, fallback: Int): Int = values.get(key).flatMap(_.toIntOption).getOrElse(fallback)

final case class RuntimeContext[S](
    queue: Queue[String],
    sessions: SessionProvider[S],
    objectStore: ObjectStoreConfigurator,
    metrics: StageMetrics,
    probe: LogProbe,
    settings: RuntimeSettings,
    stopping: () => Boolean
)

trait PipelinePlugin[S]:
  def name: String
  def run(context: RuntimeContext[S]): Unit
  def stop(): Unit
