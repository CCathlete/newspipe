package newspipe.logger

import org.scalatest.funsuite.AnyFunSuite

import java.io.{ByteArrayOutputStream, PrintStream}

final class ConsoleRendererSpec extends AnyFunSuite:
  private def output(render: ConsoleRenderer => Unit, config: RendererConfig): String =
    val bytes: ByteArrayOutputStream = new ByteArrayOutputStream()
    val stream: PrintStream = new PrintStream(bytes, true, "UTF-8")
    val renderer: ConsoleRenderer = new ConsoleRenderer(config, stream)
    render(renderer)
    renderer.close()
    bytes.toString("UTF-8")

  private val event: LogEvent = LogEvent(1L, 0L, "ingestion", "INFO", "poll wrote 3 bronze units")

  test("piped output is plain with no ANSI escapes"):
    val text: String = output(renderer => renderer.render(event), RendererConfig(animated = false, color = false, width = 120))
    assert(!text.contains("\u001b["))
    assert(text.contains("[ingestion]"))
    assert(text.contains("poll wrote 3 bronze units"))

  test("a terminal renderer animates with color and a carriage return"):
    val text: String = output(renderer => { renderer.status("queue=0 dropped=0"); renderer.render(event); renderer.frame(1) }, RendererConfig(animated = true, color = true, width = 120))
    assert(text.contains("\u001b["))
    assert(text.contains("\r"))

  test("long messages are clipped to the terminal width"):
    val text: String = output(renderer => renderer.render(event.copy(message = "x" * 200)), RendererConfig(animated = false, color = false, width = 40))
    assert(text.contains("x" * 40))
    assert(!text.contains("x" * 41))
