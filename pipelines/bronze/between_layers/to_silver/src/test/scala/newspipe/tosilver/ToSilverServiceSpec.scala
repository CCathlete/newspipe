package newspipe.tosilver

import newspipe.tosilver.application.ports.{ContentTableSink, IdentityGroupSource}
import newspipe.tosilver.application.services.ToSilverService
import newspipe.tosilver.domain.models.{IdentityGroup, SilverContent}
import org.scalatest.funsuite.AnyFunSuite

final class ToSilverServiceSpec extends AnyFunSuite:
  private final class StubGroups(result: Either[String, List[IdentityGroup]]) extends IdentityGroupSource:
    def groups(): Either[String, List[IdentityGroup]] = result

  private final class RecordingSink extends ContentTableSink:
    var contents: List[SilverContent] = Nil
    def merge(batch: List[SilverContent]): Either[String, Int] =
      contents = contents ++ batch
      Right(batch.size)

  test("one representative per identity group with its member count"):
    val sink: RecordingSink = new RecordingSink
    val service: ToSilverService = new ToSilverService(
      new StubGroups(Right(List(IdentityGroup("hash-1", 10L, "pointer-a", List("pointer-a", "pointer-b"))))),
      sink
    )
    assert(service.runOnce() == Right(1))
    assert(sink.contents == List(SilverContent("hash-1", "pointer-a", 10L, 2)))

  test("an empty group table publishes nothing"):
    val sink: RecordingSink = new RecordingSink
    assert(new ToSilverService(new StubGroups(Right(Nil)), sink).runOnce() == Right(0))
    assert(sink.contents.isEmpty)

  test("a source error is propagated without writing"):
    val sink: RecordingSink = new RecordingSink
    assert(new ToSilverService(new StubGroups(Left("boom")), sink).runOnce() == Left("boom"))
    assert(sink.contents.isEmpty)
