package newspipe.logger

import java.io.PrintStream

trait Terminal:
  def interactive: Boolean

object Terminal:
  private object Attached extends Terminal:
    def interactive: Boolean = true

  def console(console: Option[java.io.Console]): Option[Terminal] =
    console.map(_ => Attached)

final case class RendererConfig(animated: Boolean, color: Boolean, width: Int)

object RendererConfig:
  def detect(console: Option[Terminal], environment: Map[String, String]): RendererConfig =
    val terminal: Boolean = console.exists(_.interactive)
    RendererConfig(
      animated = terminal,
      color = terminal,
      width = environment.get("COLUMNS").flatMap(_.toIntOption).filter(_ > 20).getOrElse(120)
    )

final class ConsoleRenderer(config: RendererConfig, out: PrintStream) extends AutoCloseable:
  private var status: String = ""
  private var lastTick: Int = 0

  def render(event: LogEvent): Unit = synchronized {
    val line: String = format(event)
    if config.animated then out.print("\r\u001b[2K" + line + "\n" + statusFrame(lastTick))
    else out.println(line)
    out.flush()
  }

  def status(text: String): Unit = synchronized { status = text }

  def stageTitle(stage: String, index: Int): String =
    val palette: List[String] = List("36", "35", "33", "32", "34", "31")
    paint(palette(Math.floorMod(index, palette.size)), stage)

  def frame(tick: Int): Unit = synchronized {
    lastTick = tick
    if config.animated then
      out.print(statusFrame(tick))
      out.flush()
  }

  private def statusFrame(tick: Int): String =
    val spinner: String = "|/-\\".charAt(Math.floorMod(tick, 4)).toString
    "\r\u001b[2K" + paint("36", spinner) + " " + status

  private def format(event: LogEvent): String =
    val clock: String = java.time.Instant.ofEpochMilli(event.timestampMillis).atZone(java.time.ZoneOffset.UTC).toLocalTime.toString.take(8)
    val source: String = "[" + event.source + "]"
    val clipped: String = clip(event.message)
    if config.animated then
      val level: String = f"${event.level}%-5s"
      clock + " " + paint(levelColor(event.level), level) + " " + paint("35", source) + " " + clipped
    else clock + " " + event.level + " " + source + " " + clipped

  private def clip(message: String): String =
    if message.length <= config.width then message else message.take(config.width)

  private def paint(code: String, text: String): String =
    if config.color then "\u001b[" + code + "m" + text + "\u001b[0m" else text

  private def levelColor(level: String): String = level match
    case "ERROR" => "31"
    case "WARN" => "33"
    case "DEBUG" => "90"
    case _ => "32"

  def close(): Unit = synchronized {
    if config.animated then out.print("\r\u001b[2K")
    out.flush()
  }
