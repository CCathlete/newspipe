package newspipe.logger

import io.grpc.Server
import io.grpc.netty.shaded.io.grpc.netty.NettyServerBuilder

import java.util.concurrent.atomic.AtomicLong

final class LoggerServer(bindPort: Int, store: EventStore, sink: LogEvent => Unit) extends AutoCloseable:
  private val sequences: AtomicLong = new AtomicLong(0L)
  private val server: Server =
    NettyServerBuilder.forPort(bindPort)
      .addService(LogProtocol.service(event => accept(event)))
      .build()
      .start()

  private def accept(event: LogEvent): LogAck =
    val sequenced: LogEvent = event.copy(sequence = sequences.incrementAndGet())
    val stored: Boolean = store.append(sequenced)
    if stored then sink(sequenced)
    LogAck(stored, sequenced.sequence)

  def port: Int = server.getPort

  def events: Long = store.count()

  def close(): Unit =
    server.shutdownNow()
    store.close()
