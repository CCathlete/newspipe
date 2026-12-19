package newspipe.logger

import java.nio.file.{Files, Path}
import java.sql.{Connection, DriverManager, PreparedStatement, ResultSet, Statement}
import java.util.concurrent.{ArrayBlockingQueue, TimeUnit}
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}

final class EventStore(database: Path, capacity: Int) extends AutoCloseable:
  require(capacity > 0, "capacity must be positive")
  private val parent: Path = Option(database.getParent).getOrElse(Path.of("."))
  Files.createDirectories(parent)
  private val connection: Connection = DriverManager.getConnection("jdbc:sqlite:" + database.toString)
  private val pending: ArrayBlockingQueue[LogEvent] = new ArrayBlockingQueue[LogEvent](capacity)
  private val accepted: AtomicLong = new AtomicLong(0L)
  private val running: AtomicBoolean = new AtomicBoolean(true)
  private val writer: Thread = new Thread(() => writeLoop(), "newspipe-log-writer")

  private val bootstrap: Statement = connection.createStatement()
  bootstrap.execute("PRAGMA journal_mode=WAL")
  connection.setAutoCommit(false)
  bootstrap.execute("CREATE TABLE IF NOT EXISTS events (sequence INTEGER PRIMARY KEY, timestamp INTEGER NOT NULL, source TEXT NOT NULL, level TEXT NOT NULL, message TEXT NOT NULL)")
  bootstrap.close()
  connection.commit()
  writer.setDaemon(true)
  writer.start()

  def append(event: LogEvent): Boolean =
    val stored: Boolean = pending.offer(event)
    if stored then accepted.incrementAndGet()
    stored

  def count(): Long = accepted.get()

  def stored(): Long =
    val reader: Connection = DriverManager.getConnection("jdbc:sqlite:" + database.toString)
    try
      val statement: Statement = reader.createStatement()
      try
        val result: ResultSet = statement.executeQuery("SELECT COUNT(*) FROM events")
        try if result.next() then result.getLong(1) else 0L finally result.close()
      finally statement.close()
    finally reader.close()

  private def writeLoop(): Unit =
    val insert: PreparedStatement = connection.prepareStatement(
      "INSERT OR REPLACE INTO events (sequence, timestamp, source, level, message) VALUES (?, ?, ?, ?, ?)"
    )
    try
      while running.get() || !pending.isEmpty do
        val event: LogEvent = pending.poll(200L, TimeUnit.MILLISECONDS)
        if event != null then
          insert.setLong(1, event.sequence)
          insert.setLong(2, event.timestampMillis)
          insert.setString(3, event.source)
          insert.setString(4, event.level)
          insert.setString(5, event.message)
          insert.executeUpdate()
          if pending.isEmpty then connection.commit()
    finally insert.close()

  def close(): Unit =
    running.set(false)
    writer.join(5000L)
    connection.commit()
    connection.close()
