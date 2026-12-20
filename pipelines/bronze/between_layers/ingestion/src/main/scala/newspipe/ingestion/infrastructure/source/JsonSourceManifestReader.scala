package newspipe.ingestion.infrastructure.source

import io.circe.parser.parse

import newspipe.ingestion.application.ports.SourceManifestReader

import newspipe.ingestion.domain.models.SourceCandidate

import newspipe.ingestion.domain.models.SourceValidationModels.given

import java.nio.file.Files

import java.nio.file.Path

final class JsonSourceManifestReader extends SourceManifestReader:

  def read(path: String): Either[String, List[SourceCandidate]] =

    val file: Path = Path.of(path)

    if !Files.isRegularFile(file) then Left("manifest not found: " + path)

    else

      val raw: String = Files.readString(file)

      parse(raw).left.map(error => "manifest " + path + ": " + error.getMessage).flatMap { json =>

        json.as[List[SourceCandidate]].left.map(error => "manifest " + path + ": " + error.getMessage)

      }
