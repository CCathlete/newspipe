package newspipe.orchestration.cli

import org.scalatest.funsuite.AnyFunSuite

final class CommandSpec extends AnyFunSuite:
  test("run accepts the three selections"):
    assert(Command.parse(List("run", "ingestion")) == Right(Command.Run(RunSelection.Ingestion)))
    assert(Command.parse(List("run", "enrichment")) == Right(Command.Run(RunSelection.Enrichment)))
    assert(Command.parse(List("run", "all")) == Right(Command.Run(RunSelection.All)))

  test("infra accepts up, down and status"):
    assert(Command.parse(List("infra", "up")) == Right(Command.Infra(InfraAction.Up)))
    assert(Command.parse(List("infra", "down")) == Right(Command.Infra(InfraAction.Down)))
    assert(Command.parse(List("infra", "status")) == Right(Command.Infra(InfraAction.Status)))

  test("all selects both plugins in registry order"):
    assert(RunSelection.All.pluginNames == List("ingestion", "identity-grouping", "to-silver", "enrichment"))
    assert(RunSelection.Ingestion.pluginNames == List("ingestion", "identity-grouping", "to-silver"))
    assert(RunSelection.Enrichment.pluginNames == List("enrichment"))

  test("missing and unknown arguments report the usage"):
    assert(Command.parse(Nil) == Left(Command.Usage))
    assert(Command.parse(List("run")) == Left(Command.Usage))
    assert(Command.parse(List("run", "kafka")) == Left("unknown run selection: kafka"))
    assert(Command.parse(List("infra", "apply")) == Left("unknown infra action: apply"))
