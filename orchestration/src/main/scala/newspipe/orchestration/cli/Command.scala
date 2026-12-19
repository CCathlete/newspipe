package newspipe.orchestration.cli

enum InfraAction:
  case Up, Down, Status

object InfraAction:
  def parse(token: String): Either[String, InfraAction] = token match
    case "up" => Right(InfraAction.Up)
    case "down" => Right(InfraAction.Down)
    case "status" => Right(InfraAction.Status)
    case other => Left("unknown infra action: " + other)

sealed trait Command

object Command:
  final case class Run(selection: RunSelection) extends Command
  final case class Infra(action: InfraAction) extends Command

  val Usage: String =
    "usage: newspipe run <ingestion|enrichment|all> | newspipe infra <up|down|status>"

  def parse(args: List[String]): Either[String, Command] = args match
    case List("run", selection) => RunSelection.parse(selection).map(Run.apply)
    case List("infra", action) => InfraAction.parse(action).map(Infra.apply)
    case _ => Left(Usage)
