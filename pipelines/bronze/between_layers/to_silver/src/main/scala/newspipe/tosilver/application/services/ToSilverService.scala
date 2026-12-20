package newspipe.tosilver.application.services

import newspipe.tosilver.application.ports.{ContentTableSink, IdentityGroupSource}
import newspipe.tosilver.domain.models.SilverContent

final class ToSilverService(source: IdentityGroupSource, sink: ContentTableSink):
  def runOnce(): Either[String, Int] =
    source.groups().flatMap { groups =>
      val contents: List[SilverContent] = groups.map(group => SilverContent(group.contentHash, group.representative, group.contentLength, group.members.size))
      sink.merge(contents)
    }
