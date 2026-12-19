package newspipe.orchestration.infra

import java.nio.file.Path

trait ProcessRunner:
  def run(command: List[String], directory: Path): Either[String, Int]
