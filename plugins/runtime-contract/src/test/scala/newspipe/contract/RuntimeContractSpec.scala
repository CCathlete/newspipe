package newspipe.contract

import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration.*

final class RuntimeContractSpec extends AnyFunSuite:
  private final class StubQueue extends Queue[String]:
    private val items: scala.collection.mutable.ArrayBuffer[String] = scala.collection.mutable.ArrayBuffer.empty[String]
    def publish(value: String, timeout: FiniteDuration): Boolean =
      items += value
      true
    def poll(max: Int): List[Queued[String]] =
      val taken: List[String] = items.take(max).toList
      items.dropInPlace(max)
      taken.zipWithIndex.map { case (value, index) => Queued(index.toLong, value) }
    def commit(item: Queued[String]): Unit = ()
    def size: Int = items.size

  private final class StubProbe extends LogProbe:
    val lines: scala.collection.mutable.ArrayBuffer[String] = scala.collection.mutable.ArrayBuffer.empty[String]
    def emit(source: String, level: LogLevel, message: String): Unit = lines += source + ":" + level.toString + ":" + message
    def dropped: Long = 0L
    def close(): Unit = ()

  private final class StubObjectStore extends ObjectStoreConfigurator:
    val calls: scala.collection.mutable.ArrayBuffer[String] = scala.collection.mutable.ArrayBuffer.empty[String]
    def configure(endpoint: String, pathStyle: Boolean, accessKey: String, secretKey: String): Unit =
      calls += endpoint + ":" + pathStyle.toString + ":" + accessKey + ":" + secretKey

  test("RuntimeSettings reads an int and falls back on a missing key"):
    val settings: RuntimeSettings = RuntimeSettings(Map("workers" -> "4"))
    assert(settings.int("workers", 1) == 4)
    assert(settings.int("absent", 7) == 7)

  test("a Queue round-trips a value and commit is part of the port"):
    val queue: Queue[String] = new StubQueue
    assert(queue.publish("first", 10.millis))
    val polled: List[Queued[String]] = queue.poll(1)
    assert(polled.map(_.value) == List("first"))
    queue.commit(polled.head)

  test("RuntimeContext carries the session type without a cast"):
    val sessions: SessionProvider[String] = new SessionProvider[String]:
      def session(): String = "spark-handle"
    val objectStore: StubObjectStore = new StubObjectStore
    val context: RuntimeContext[String] = RuntimeContext(new StubQueue, sessions, objectStore, new StageMetrics, new StubProbe, RuntimeSettings(Map.empty[String, String]), () => false)
    assert(context.sessions.session() == "spark-handle")
    context.objectStore.configure("http://localhost:9000", true, "minioadmin", "minioadminpassword")
    assert(objectStore.calls == List("http://localhost:9000:true:minioadmin:minioadminpassword"))
    assert(!context.stopping())
