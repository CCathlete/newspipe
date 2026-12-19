package newspipe.orchestration.infra

import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.{Files, Path}
import scala.collection.mutable.ArrayBuffer

final class SubprocessInfraSpec extends AnyFunSuite:
  private final class RecordingRunner(result: Either[String, Int]) extends ProcessRunner:
    val calls: ArrayBuffer[(List[String], Path)] = ArrayBuffer.empty[(List[String], Path)]
    def run(command: List[String], directory: Path): Either[String, Int] =
      calls += ((command, directory))
      result

  private def tempState(): Path =
    Files.createTempDirectory("newspipe-infra").resolve("launcher.state")

  test("up applies the trimmed Terraform in the infra root and reports readiness"):
    val runner: RecordingRunner = new RecordingRunner(Right(0))
    val infra: SubprocessInfra = new SubprocessInfra(runner, () => true, Path.of("/tmp/infra root"), tempState())
    assert(infra.up() == Right(Readiness(List("rustfs"), Nil)))
    assert(runner.calls.map(_._1).toList == List(SubprocessInfra.Apply))
    assert(runner.calls.map(_._2).toList == List(Path.of("/tmp/infra root")))

  test("up propagates a terraform failure and a missing object store"):
    val failed: SubprocessInfra = new SubprocessInfra(new RecordingRunner(Right(2)), () => true, Path.of("/tmp"), tempState())
    assert(failed.up() == Left("terraform apply exited 2"))
    val unreachable: SubprocessInfra = new SubprocessInfra(new RecordingRunner(Right(0)), () => false, Path.of("/tmp"), tempState())
    assert(unreachable.up() == Right(Readiness(Nil, List("rustfs"))))

  test("record writes the current process and clear removes the state"):
    val state: Path = tempState()
    val infra: SubprocessInfra = new SubprocessInfra(new RecordingRunner(Right(0)), () => true, Path.of("/tmp"), state)
    assert(infra.record(List("ingestion", "enrichment")).isRight)
    val report: InfraStatus = infra.status().getOrElse(fail("status must read the state"))
    assert(report.readiness.ready)
    assert(report.pipeline.map(_.plugins) == Some(List("ingestion", "enrichment")))
    assert(report.pipeline.map(_.pid) == Some(ProcessHandle.current().pid()))
    assert(infra.clear().isRight)
    assert(infra.status().map(_.pipeline) == Right(None))

  test("down stops a recorded process, destroys only the RustFS containers and clears the state"):
    val state: Path = tempState()
    Files.createDirectories(state.getParent)
    Files.writeString(state, "999999999\t-ingestion\tlast poll\n")
    val runner: RecordingRunner = new RecordingRunner(Right(0))
    val infra: SubprocessInfra = new SubprocessInfra(runner, () => true, Path.of("/tmp"), state)
    assert(infra.down() == Right(0))
    assert(!Files.exists(state))
    assert(runner.calls.map(_._1).toList == List(SubprocessInfra.Destroy))
    assert(SubprocessInfra.Destroy.contains("-target=docker_container.rustfs"))
    assert(!SubprocessInfra.Destroy.contains("-target=docker_network.my_shared_network"))

  test("down reports a terraform destroy failure and keeps the state"):
    val state: Path = tempState()
    Files.createDirectories(state.getParent)
    Files.writeString(state, "999999999\t-ingestion\tlast poll\n")
    val infra: SubprocessInfra = new SubprocessInfra(new RecordingRunner(Right(1)), () => true, Path.of("/tmp"), state)
    assert(infra.down() == Left("terraform destroy exited 1"))
    assert(Files.exists(state))
