package newspipe.identity

import newspipe.identity.application.ports.{ContentReader, IdentityGroupSink, PointerSource}
import newspipe.identity.application.services.IdentityGroupingService
import newspipe.identity.domain.models.{IdentityGroup, PointerRow}
import org.scalatest.funsuite.AnyFunSuite

final class IdentityGroupingServiceSpec extends AnyFunSuite:
  private final class StubPointers(rows: List[PointerRow]) extends PointerSource:
    def pending(): Either[String, List[PointerRow]] = Right(rows)

  private final class StubReader(files: Map[String, Array[Byte]]) extends ContentReader:
    def bytes(pointer: String): Either[String, Array[Byte]] =
      files.get(pointer).toRight("unreadable " + pointer)

  private final class RecordingSink extends IdentityGroupSink:
    var groups: List[IdentityGroup] = Nil
    def merge(batch: List[IdentityGroup]): Either[String, Int] =
      groups = groups ++ batch
      Right(batch.size)

  test("equal content from two pointers forms one group with both members"):
    val sink: RecordingSink = new RecordingSink
    val service: IdentityGroupingService = new IdentityGroupingService(
      new StubPointers(List(PointerRow("a", "feed-1"), PointerRow("b", "feed-2"))),
      new StubReader(Map("a" -> "same".getBytes("UTF-8"), "b" -> "same".getBytes("UTF-8"))),
      sink
    )
    assert(service.runOnce() == Right(1))
    assert(sink.groups.size == 1)
    assert(sink.groups.head.members == List("a", "b"))
    assert(sink.groups.head.representative == "a")

  test("different content forms separate groups"):
    val sink: RecordingSink = new RecordingSink
    val service: IdentityGroupingService = new IdentityGroupingService(
      new StubPointers(List(PointerRow("a", "feed-1"), PointerRow("b", "feed-2"))),
      new StubReader(Map("a" -> "one".getBytes("UTF-8"), "b" -> "two".getBytes("UTF-8"))),
      sink
    )
    assert(service.runOnce() == Right(2))
    assert(sink.groups.map(_.members.size) == List(1, 1))

  test("unreadable pointers are skipped"):
    val sink: RecordingSink = new RecordingSink
    val service: IdentityGroupingService = new IdentityGroupingService(
      new StubPointers(List(PointerRow("a", "feed-1"), PointerRow("missing", "feed-2"))),
      new StubReader(Map("a" -> "one".getBytes("UTF-8"))),
      sink
    )
    assert(service.runOnce() == Right(1))
    assert(sink.groups.head.members == List("a"))
