package newspipe.orchestration.infra

import java.nio.file.Path
import scala.jdk.CollectionConverters.*

final class JvmProcessRunner extends ProcessRunner:
  def run(command: List[String], directory: Path): Either[String, Int] =
    if command.isEmpty then Left("empty command")
    else
      val builder: ProcessBuilder = new ProcessBuilder(command.asJava)
      builder.directory(directory.toFile)
      builder.inheritIO()
      try
        val process: Process = builder.start()
        Right(process.waitFor())
      catch
        case error: java.io.IOException =>
          Left("cannot run " + command.head + ": " + error.getMessage)
        case error: InterruptedException =>
          Thread.currentThread().interrupt()
          Left("interrupted while running " + command.head + ": " + error.getMessage)
