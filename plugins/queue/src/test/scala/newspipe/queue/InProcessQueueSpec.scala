package newspipe.queue

import newspipe.contract.Queued
import org.scalatest.funsuite.AnyFunSuite

import scala.concurrent.duration.*

final class InProcessQueueSpec extends AnyFunSuite:
  test("publish then poll keeps FIFO order"):
    val queue: InProcessQueue[String] = InProcessQueue[String](2)
    assert(queue.publish("first", 10.millis))
    assert(queue.publish("second", 10.millis))
    assert(queue.poll(2).map(_.value) == List("first", "second"))

  test("commit is a no-op and never re-delivers"):
    val queue: InProcessQueue[String] = InProcessQueue[String](2)
    assert(queue.publish("only", 10.millis))
    val polled: List[Queued[String]] = queue.poll(1)
    queue.commit(polled.head)
    assert(queue.poll(1).isEmpty)

  test("a full queue rejects with backpressure instead of growing"):
    val queue: InProcessQueue[String] = InProcessQueue[String](1)
    assert(queue.publish("kept", 10.millis))
    assert(!queue.publish("rejected", 10.millis))
    assert(queue.size == 1)
