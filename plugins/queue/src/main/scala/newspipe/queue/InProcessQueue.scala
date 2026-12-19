package newspipe.queue

import newspipe.contract.{Queue, Queued}

import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicLong
import scala.concurrent.duration.FiniteDuration

final class InProcessQueue[A](capacity: Int) extends Queue[A]:
  require(capacity > 0, "capacity must be positive")
  private val buffer: ArrayBlockingQueue[Queued[A]] = new ArrayBlockingQueue[Queued[A]](capacity)
  private val tokens: AtomicLong = new AtomicLong(0L)

  def publish(value: A, timeout: FiniteDuration): Boolean =
    buffer.offer(Queued(tokens.incrementAndGet(), value), timeout.toMillis, TimeUnit.MILLISECONDS)

  def poll(max: Int): List[Queued[A]] =
    val collected: scala.collection.mutable.ListBuffer[Queued[A]] = scala.collection.mutable.ListBuffer.empty[Queued[A]]
    var index: Int = 0
    while index < max do
      val next: Queued[A] = buffer.poll()
      if next == null then index = max
      else
        collected += next
        index += 1
    collected.toList

  def commit(item: Queued[A]): Unit = ()

  def size: Int = buffer.size

object InProcessQueue:
  def apply[A](capacity: Int): InProcessQueue[A] = new InProcessQueue[A](capacity)
