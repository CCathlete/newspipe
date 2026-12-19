package newspipe.orchestration.infra

final case class Readiness(present: List[String], missing: List[String]):
  def ready: Boolean = missing.isEmpty

final case class PipelineState(pid: Long, plugins: List[String], lastPoll: String)

final case class InfraStatus(readiness: Readiness, pipeline: Option[PipelineState])

trait InfraPort:
  def up(): Either[String, Readiness]
  def down(): Either[String, Int]
  def status(): Either[String, InfraStatus]
  def record(plugins: List[String]): Either[String, Unit]
  def clear(): Either[String, Unit]
