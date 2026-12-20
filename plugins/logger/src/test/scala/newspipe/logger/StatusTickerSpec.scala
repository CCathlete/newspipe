package newspipe.logger

import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayOutputStream, PrintStream}
import java.util.concurrent.{CountDownLatch, Executors, ScheduledExecutorService, TimeUnit}
import scala.collection.mutable.ArrayBuffer

final class StatusTickerSpec extends AnyFunSuite:
  private def renderer(bytes: ByteArrayOutputStream): ConsoleRenderer =
    new ConsoleRenderer(RendererConfig(animated = true, color = false, width = 120), new PrintStream(bytes, true, "UTF-8"))

  private def executor(): ScheduledExecutorService =
    Executors.newSingleThreadScheduledExecutor()

  test("a tick writes the status and advances the spinner"):
    val bytes: ByteArrayOutputStream = new ByteArrayOutputStream()
    val statuses: ArrayBuffer[String] = ArrayBuffer("queue=3", "queue=2")
    val ticker: StatusTicker = new StatusTicker(renderer(bytes), () => statuses.remove(0), executor(), 1000L)
    try
      ticker.tickOnce()
      ticker.tickOnce()
      val text: String = bytes.toString("UTF-8")
      assert(text.contains("queue=3"))
      assert(text.contains("queue=2"))
      assert(text.contains("| "))
      assert(text.contains("/ "))
    finally ticker.close()

  test("start schedules ticks on the executor and close stops them"):
    val bytes: ByteArrayOutputStream = new ByteArrayOutputStream()
    val ticks: CountDownLatch = new CountDownLatch(2)
    val ticker: StatusTicker = new StatusTicker(renderer(bytes), () => { ticks.countDown(); "queue=0" }, executor(), 10L)
    ticker.start()
    assert(ticks.await(2, TimeUnit.SECONDS))
    ticker.close()

  test("from builds a ticker only for an animated renderer"):
    val bytes: ByteArrayOutputStream = new ByteArrayOutputStream()
    val console: ConsoleRenderer = renderer(bytes)
    assert(StatusTicker.from(RendererConfig(animated = false, color = false, width = 80), console, () => "status").isEmpty)
    val animated: Option[StatusTicker] = StatusTicker.from(RendererConfig(animated = true, color = false, width = 80), console, () => "status")
    assert(animated.nonEmpty)
    animated.foreach(_.close())
