package newspipe.logger

import io.grpc.{ManagedChannel, ManagedChannelBuilder}
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}

final class LoggerServerSpec extends AnyFunSuite:
  private def await(condition: () => Boolean): Unit =
    val deadline: Long = System.nanoTime() + 5000000000L
    while !condition() && System.nanoTime() < deadline do Thread.sleep(10L)
    assert(condition())

  test("events from two sources persist in one ordered stream"):
    val directory: Path = Files.createTempDirectory("newspipe-logger")
    val database: Path = directory.resolve("events.db")
    val store: EventStore = new EventStore(database, 64)
    val rendered: scala.collection.mutable.ArrayBuffer[LogEvent] = scala.collection.mutable.ArrayBuffer.empty[LogEvent]
    val server: LoggerServer = new LoggerServer(0, store, event => rendered += event)
    val channel: ManagedChannel = ManagedChannelBuilder.forAddress("127.0.0.1", server.port).usePlaintext().build()
    try
      val first: LogAck = LogProtocol.emit(channel, LogEvent(0L, 1L, "ingestion", "INFO", "first"))
      val second: LogAck = LogProtocol.emit(channel, LogEvent(0L, 2L, "enrichment", "WARN", "second"))
      assert(first.accepted)
      assert(second.accepted)
      await(() => store.stored() == 2L)
      assert(rendered.map(_.source) == Seq("ingestion", "enrichment"))
      assert(first.sequence < second.sequence)
    finally
      channel.shutdownNow()
      server.close()
