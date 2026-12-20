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

  private final class FakeConsole extends Terminal:
    def interactive: Boolean = true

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

  test("detect with an attached console animates and colors"):
    val detected: RendererConfig = RendererConfig.detect(Some(new FakeConsole), Map("COLUMNS" -> "100"))
    assert(detected.animated)
    assert(detected.color)
    assert(detected.width == 100)

  test("detect without a console stays plain and reads the width from COLUMNS"):
    val detected: RendererConfig = RendererConfig.detect(None, Map("COLUMNS" -> "80"))
    assert(!detected.animated)
    assert(!detected.color)
    assert(detected.width == 80)

  test("detect clamps a too-narrow COLUMNS to the default width"):
    assert(RendererConfig.detect(None, Map("COLUMNS" -> "10")).width == 120)
    assert(RendererConfig.detect(None, Map.empty[String, String]).width == 120)

  test("an event after a frame keeps the advanced spinner"):
    val text: String = output(renderer => { renderer.frame(1); renderer.render(event) }, RendererConfig(animated = true, color = false, width = 120))
    assert(!text.contains("| "))

  test("stage titles get distinct stable colours by index"):
    val renderer: ConsoleRenderer = new ConsoleRenderer(RendererConfig(animated = true, color = true, width = 120), new PrintStream(new ByteArrayOutputStream()))
    assert(renderer.stageTitle("ingestion", 0) != renderer.stageTitle("enrichment", 1))
    assert(renderer.stageTitle("ingestion", 0) == renderer.stageTitle("ingestion", 0))
