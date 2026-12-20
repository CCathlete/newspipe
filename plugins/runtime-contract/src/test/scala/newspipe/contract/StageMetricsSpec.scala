package newspipe.contract

import org.scalatest.funsuite.AnyFunSuite

final class StageMetricsSpec extends AnyFunSuite:
  test("counters are per stage and ok only advances through ok or record"):
    val metrics: StageMetrics = new StageMetrics
    metrics.pending("enrichment", 5L)
    metrics.record("enrichment")
    metrics.ok("enrichment", 2L)
    metrics.pending("ingestion", 2L)
    val snapshot: Map[String, StageTotals] = metrics.snapshot
    assert(snapshot("enrichment") == StageTotals(5L, 3L))
    assert(snapshot("ingestion") == StageTotals(2L, 0L))

  test("pending can fall without advancing ok"):
    val metrics: StageMetrics = new StageMetrics
    metrics.pending("enrichment", 4L)
    metrics.pending("enrichment", 3L)
    assert(metrics.snapshot("enrichment") == StageTotals(3L, 0L))

  test("concurrent increments are not lost"):
    val metrics: StageMetrics = new StageMetrics
    val threads: List[Thread] = (1 to 4).toList.map(_ => new Thread(() => (1 to 1000).foreach(_ => metrics.record("enrichment"))))
    threads.foreach(_.start())
    threads.foreach(_.join())
    assert(metrics.snapshot("enrichment") == StageTotals(0L, 4000L))
