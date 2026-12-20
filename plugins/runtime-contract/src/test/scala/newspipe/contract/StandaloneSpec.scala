package newspipe.contract

import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration.*

final class StandaloneSpec extends AnyFunSuite:
  test("the standalone queue round-trips and commits as a no-op"):
    val queue: StandaloneQueue[String] = new StandaloneQueue[String](2)
    assert(queue.publish("first", 10.millis))
    val polled: List[Queued[String]] = queue.poll(1)
    assert(polled.map(_.value) == List("first"))
    queue.commit(polled.head)

  test("the standalone queue returns an empty poll when drained"):
    val queue: StandaloneQueue[String] = new StandaloneQueue[String](2)
    assert(queue.poll(5).isEmpty)

  test("the map object store writes every s3a key"):
    val entries: scala.collection.mutable.Map[String, String] = scala.collection.mutable.Map.empty[String, String]
    val store: MapObjectStore = new MapObjectStore((key, value) => entries(key) = value)
    store.configure("http://localhost:9000", true, "minioadmin", "minioadminpassword")
    assert(entries("fs.s3a.endpoint") == "http://localhost:9000")
    assert(entries("fs.s3a.path.style.access") == "true")
    assert(entries("fs.s3a.access.key") == "minioadmin")
    assert(entries("fs.s3a.secret.key") == "minioadminpassword")
    assert(entries.contains("fs.s3a.aws.credentials.provider"))
