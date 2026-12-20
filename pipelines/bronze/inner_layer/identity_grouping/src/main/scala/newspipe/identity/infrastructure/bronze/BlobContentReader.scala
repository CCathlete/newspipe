package newspipe.identity.infrastructure.bronze

import newspipe.identity.application.ports.ContentReader
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FSDataInputStream, Path}

import scala.util.Try

final class BlobContentReader(hadoop: Configuration) extends ContentReader:
  def bytes(pointer: String): Either[String, Array[Byte]] =
    Try {
      val path: Path = new Path(pointer)
      val stream: FSDataInputStream = path.getFileSystem(hadoop).open(path)
      try stream.readAllBytes() finally stream.close()
    }.toEither.left.map(error => pointer + ": " + error.getMessage)
