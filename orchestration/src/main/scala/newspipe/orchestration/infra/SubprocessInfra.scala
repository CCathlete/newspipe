package newspipe.orchestration.infra

import java.net.URI
import java.net.http.{HttpClient, HttpRequest, HttpResponse}
import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Path, Paths}
import java.time.Duration
import scala.jdk.CollectionConverters.*

final class SubprocessInfra(
    runner: ProcessRunner,
    storeReachable: () => Boolean,
    infraRoot: Path,
    stateFile: Path
) extends InfraPort:
  def up(): Either[String, Readiness] =
    runner.run(SubprocessInfra.Apply, infraRoot) match
      case Left(error) => Left(error)
      case Right(code) if code != 0 => Left("terraform apply exited " + code.toString)
      case Right(_) => Right(readiness)

  def readiness: Readiness =
    if storeReachable() then Readiness(List("rustfs"), Nil)
    else Readiness(Nil, List("rustfs"))

  def down(): Either[String, Int] =
    readState().map {
      case None => 0
      case Some(state) => terminate(state.pid)
    }.flatMap { stopped =>
      runner.run(SubprocessInfra.Destroy, infraRoot) match
        case Left(error) => Left(error)
        case Right(code) if code != 0 => Left("terraform destroy exited " + code.toString)
        case Right(_) => clear().map(_ => stopped)
    }

  def status(): Either[String, InfraStatus] =
    readState().map(state => InfraStatus(readiness, state))

  def record(plugins: List[String]): Either[String, Unit] =
    writeState(PipelineState(ProcessHandle.current().pid(), plugins, ""))

  def clear(): Either[String, Unit] =
    try
      Files.deleteIfExists(stateFile)
      Right(())
    catch case error: java.io.IOException => Left("cannot clear state: " + error.getMessage)

  private def writeState(state: PipelineState): Either[String, Unit] =
    val row: String = state.pid.toString + "\t" + state.plugins.mkString(",") + "\t" + state.lastPoll + "\n"
    try
      Option(stateFile.getParent).foreach(parent => Files.createDirectories(parent))
      Files.writeString(stateFile, row, StandardCharsets.UTF_8)
      Right(())
    catch case error: java.io.IOException => Left("cannot write state: " + error.getMessage)

  private def readState(): Either[String, Option[PipelineState]] =
    if !Files.isRegularFile(stateFile) then Right(None)
    else
      try
        val lines: List[String] = Files.readAllLines(stateFile, StandardCharsets.UTF_8).asScala.toList
        val parsed: Option[PipelineState] = lines.iterator.flatMap { line =>
          line.split("\t", 3).toList match
            case pid :: plugins :: last :: Nil =>
              pid.toLongOption.map(value => PipelineState(value, plugins.split(",").toList.filter(_.nonEmpty), last))
            case _ => None
        }.nextOption()
        Right(parsed)
      catch case error: java.io.IOException => Left("cannot read state: " + error.getMessage)

  private def terminate(pid: Long): Int =
    val handle: java.util.Optional[ProcessHandle] = ProcessHandle.of(pid)
    if handle.isEmpty then 0
    else
      val process: ProcessHandle = handle.get()
      if !process.isAlive then 0
      else
        process.destroy()
        val deadline: Long = System.nanoTime() + 15000000000L
        while process.isAlive && System.nanoTime() < deadline do Thread.sleep(250L)
        if process.isAlive then process.destroyForcibly()
        1

object SubprocessInfra:
  val InfraRoot: Path = Paths.get(System.getProperty("user.home"), "Repos", "pipeline_infra")
  val StateFile: Path = Paths.get("/tmp", "newspipe-launcher.state")
  val RustfsHealth: URI = URI.create("http://localhost:9000/health")
  val Apply: List[String] = List("terraform", "apply", "-auto-approve")
  val Destroy: List[String] = List(
    "terraform",
    "destroy",
    "-auto-approve",
    "-target=docker_container.rustfs_init",
    "-target=docker_container.rustfs"
  )

  def storeReachable(): Boolean =
    val client: HttpClient = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2L)).build()
    val request: HttpRequest = HttpRequest.newBuilder(RustfsHealth).timeout(Duration.ofSeconds(2L)).GET().build()
    try
      val response: HttpResponse[String] = client.send(request, HttpResponse.BodyHandlers.ofString())
      response.statusCode() == 200
    catch
      case _: java.io.IOException => false
      case _: InterruptedException =>
        Thread.currentThread().interrupt()
        false

  def default: SubprocessInfra =
    new SubprocessInfra(new JvmProcessRunner, () => storeReachable(), InfraRoot, StateFile)
