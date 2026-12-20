package newspipe.logger

import java.util.concurrent.{Executors, ScheduledExecutorService, ThreadFactory, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger

final class StatusTicker(
    renderer: ConsoleRenderer,
    status: () => String,
    executor: ScheduledExecutorService,
    periodMillis: Long
) extends AutoCloseable:
  private val tick: AtomicInteger = new AtomicInteger(0)

  def tickOnce(): Unit =
    renderer.status(status())
    renderer.frame(tick.getAndIncrement())

  def start(): Unit =
    executor.scheduleAtFixedRate(new Runnable { def run(): Unit = tickOnce() }, periodMillis, periodMillis, TimeUnit.MILLISECONDS)
    ()

  def close(): Unit =
    executor.shutdownNow()
    ()

object StatusTicker:
  def from(rendererConfig: RendererConfig, renderer: ConsoleRenderer, status: () => String, periodMillis: Long = 250L): Option[StatusTicker] =
    if rendererConfig.animated then Some(daemon(renderer, status, periodMillis)) else None

  def daemon(renderer: ConsoleRenderer, status: () => String, periodMillis: Long): StatusTicker =
    val factory: ThreadFactory = new ThreadFactory:
      def newThread(runnable: Runnable): Thread =
        val thread: Thread = new Thread(runnable, "newspipe-status-ticker")
        thread.setDaemon(true)
        thread
    new StatusTicker(renderer, status, Executors.newSingleThreadScheduledExecutor(factory), periodMillis)
