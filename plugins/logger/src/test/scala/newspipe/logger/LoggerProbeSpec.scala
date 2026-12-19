package newspipe.logger

import newspipe.contract.LogLevel
import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayOutputStream, PrintStream}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLong

final class LoggerProbeSpec extends AnyFunSuite:
  private def await(condition: () => Boolean): Unit =
    val deadline: Long = System.nanoTime() + 5000000000L
    while !condition() && System.nanoTime() < deadline do Thread.sleep(10L)
    assert(condition())

  test("probe delivers events without blocking the caller"):
    val delivered: AtomicLong = new AtomicLong(0L)
    val probe: LoggerProbe = new LoggerProbe(8, System.err, _ => delivered.incrementAndGet(), () => ())
    try
      probe.emit("ingestion", LogLevel.Info, "first")
      probe.emit("enrichment", LogLevel.Warn, "second")
      await(() => delivered.get() == 2L)
    finally probe.close()

  test("a flooded probe drops oldest and counts drops"):
    val gate: CountDownLatch = new CountDownLatch(1)
    val probe: LoggerProbe = new LoggerProbe(2, System.err, _ => gate.await(), () => ())
    try
      var index: Int = 0
      while index < 20 do
        probe.emit("ingestion", LogLevel.Info, "event " + index)
        index += 1
      assert(probe.dropped > 0L)
      assert(probe.queued <= 2)
    finally
      gate.countDown()
      probe.close()

  test("an unreachable logger falls back to stderr"):
    val fallbackBytes: ByteArrayOutputStream = new ByteArrayOutputStream()
    val fallback: PrintStream = new PrintStream(fallbackBytes, true, "UTF-8")
    val probe: LoggerProbe = new LoggerProbe(4, fallback, _ => throw new RuntimeException("logger down"), () => ())
    try
      probe.emit("ingestion", LogLevel.Error, "kept running")
      await(() => fallbackBytes.toString("UTF-8").contains("log fallback"))
    finally probe.close()
