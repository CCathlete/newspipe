package newspipe.contract

import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.FiniteDuration

final class StandaloneQueue[A](capacity: Int) extends Queue[A]:
  private val buffer: ArrayBlockingQueue[A] = new ArrayBlockingQueue[A](capacity)
  private val tokens: AtomicLong = new AtomicLong(0L)

  def publish(value: A, timeout: FiniteDuration): Boolean =
    buffer.offer(value, timeout.toMillis, TimeUnit.MILLISECONDS)

  def poll(max: Int): List[Queued[A]] =
    val collected: scala.collection.mutable.ListBuffer[Queued[A]] = scala.collection.mutable.ListBuffer.empty[Queued[A]]
    var index: Int = 0
    while index < max do
      val next: A = buffer.poll()
      if next == null then index = max
      else
        collected += Queued(tokens.incrementAndGet(), next)
        index += 1
    collected.toList

  def commit(item: Queued[A]): Unit = ()

  def size: Int = buffer.size

final class StderrProbe extends LogProbe:
  def emit(source: String, level: LogLevel, message: String): Unit =
    System.err.println(source + " " + level.toString + " " + message)
  def dropped: Long = 0L
  def close(): Unit = ()

final class MapObjectStore(set: (String, String) => Unit) extends ObjectStoreConfigurator:
  def configure(endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Unit =
    set("fs.s3a.endpoint", endpoint)
    set("fs.s3a.path.style.access", pathStyle.toString)
    set("fs.s3a.access.key", accessKey)
    set("fs.s3a.secret.key", secretKey)
    set("fs.s3a.aws.credentials.provider", "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
