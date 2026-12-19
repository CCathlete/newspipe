package newspipe.logger

import newspipe.contract.{LogLevel, LogProbe}

import java.io.PrintStream
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

final class LoggerProbe(
    capacity: Int,
    fallback: PrintStream,
    deliver: LogEvent => Unit,
    shutdown: () => Unit
) extends LogProbe with AutoCloseable:
  require(capacity > 0, "capacity must be positive")
  private val pending: ArrayBlockingQueue[LogEvent] = new ArrayBlockingQueue[LogEvent](capacity)
  private val droppedCount: AtomicLong = new AtomicLong(0L)
  private val running: AtomicBoolean = new AtomicBoolean(true)
  private val sender: Thread = new Thread(() => sendLoop(), "newspipe-log-probe")

  sender.setDaemon(true)
  sender.start()

  def emit(source: String, level: LogLevel, message: String): Unit =
    val event: LogEvent = LogEvent(0L, System.currentTimeMillis(), source, level.toString.toUpperCase, message)
    if !pending.offer(event) then
      pending.poll()
      droppedCount.incrementAndGet()
      pending.offer(event)

  def dropped: Long = droppedCount.get()

  def queued: Int = pending.size

  private def sendLoop(): Unit =
    while running.get() || !pending.isEmpty do
      val event: LogEvent = pending.poll(100L, TimeUnit.MILLISECONDS)
      if event != null then
        try deliver(event)
        catch case error: Exception => fallback.println("log fallback " + event.source + " " + event.level + " " + event.message)

  def close(): Unit =
    running.set(false)
    shutdown()
    sender.join(2000L)

object LoggerProbe:
  def grpc(port: Int, capacity: Int, fallback: PrintStream): LoggerProbe =
    val channel: io.grpc.ManagedChannel = io.grpc.ManagedChannelBuilder.forAddress("127.0.0.1", port).usePlaintext().build()
    new LoggerProbe(capacity, fallback, event => { LogProtocol.emit(channel, event); () }, () => channel.shutdownNow())
