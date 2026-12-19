package newspipe.orchestration

import newspipe.orchestration.cli.{Command, InfraAction, RunSelection}
import newspipe.orchestration.infra.{InfraPort, InfraStatus, Readiness, SubprocessInfra}

object Main:
  def main(args: Array[String]): Unit =
    Command.parse(args.toList).flatMap(dispatch) match
      case Left(error) =>
        System.err.println(error)
        if error != Command.Usage then System.err.println(Command.Usage)
        sys.exit(2)
      case Right(_) => ()

  def dispatch(command: Command): Either[String, Unit] = command match
    case Command.Run(selection) => run(selection)
    case Command.Infra(action) => infra(action)

  private def run(selection: RunSelection): Either[String, Unit] =
    val infraPort: InfraPort = SubprocessInfra.default
    infraPort.record(selection.pluginNames) match
      case Left(error) => Left(error)
      case Right(_) =>
        try
          RunMode.boot(selection)
          Right(())
        finally
          infraPort.clear()
          ()

  private def infra(action: InfraAction): Either[String, Unit] =
    val infraPort: InfraPort = SubprocessInfra.default
    action match
      case InfraAction.Up => infraPort.up().map(printReady)
      case InfraAction.Down => infraPort.down().map(printStopped)
      case InfraAction.Status => infraPort.status().map(printStatus)

  private def printReady(readiness: Readiness): Unit =
    println("ready: " + readiness.present.mkString(", "))

  private def printStopped(stopped: Int): Unit =
    println("stopped " + stopped.toString + " orchestrator process(es)")

  private def printStatus(status: InfraStatus): Unit =
    println("infra present: " + (if status.readiness.present.isEmpty then "none" else status.readiness.present.mkString(", ")))
    if status.readiness.missing.nonEmpty then
      println("infra missing: " + status.readiness.missing.mkString(", "))
    status.pipeline match
      case None => println("orchestrator: not running")
      case Some(state) =>
        println("orchestrator: pid=" + state.pid.toString + " plugins=" + state.plugins.mkString(","))
        if state.lastPoll.nonEmpty then println("last poll: " + state.lastPoll)
