package newspipe.contract

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicLong

final case class StageTotals(pending: Long, ok: Long)

final class StageMetrics:
  private val pendingCounts: ConcurrentHashMap[String, AtomicLong] = new ConcurrentHashMap[String, AtomicLong]
  private val okCounts: ConcurrentHashMap[String, AtomicLong] = new ConcurrentHashMap[String, AtomicLong]

  def pending(stage: String, value: Long): Unit =
    counter(pendingCounts, stage).set(value)

  def ok(stage: String, count: Long): Unit =
    counter(okCounts, stage).addAndGet(count)
    ()

  def record(stage: String): Unit = ok(stage, 1L)

  def snapshot: Map[String, StageTotals] =
    val stages: scala.collection.mutable.Set[String] = scala.collection.mutable.Set.empty[String]
    pendingCounts.keySet().forEach(stage => { stages += stage; () })
    okCounts.keySet().forEach(stage => { stages += stage; () })
    stages.toList.sorted.map { stage =>
      stage -> StageTotals(
        Option(pendingCounts.get(stage)).map(_.get()).getOrElse(0L),
        Option(okCounts.get(stage)).map(_.get()).getOrElse(0L)
      )
    }.toMap

  private def counter(counts: ConcurrentHashMap[String, AtomicLong], stage: String): AtomicLong =
    counts.computeIfAbsent(stage, _ => new AtomicLong(0L))
