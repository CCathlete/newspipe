package newspipe.enrichment

import newspipe.contract.{LogLevel, LogProbe}

import scala.collection.mutable.ArrayBuffer

final class RecordingProbe extends LogProbe:
  val events: ArrayBuffer[(String, LogLevel, String)] = ArrayBuffer.empty[(String, LogLevel, String)]

  def emit(source: String, level: LogLevel, message: String): Unit =
    events += ((source, level, message))

  def dropped: Long = 0L

  def close(): Unit = ()
