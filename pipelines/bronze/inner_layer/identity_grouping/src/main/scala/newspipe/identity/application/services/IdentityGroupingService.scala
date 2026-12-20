package newspipe.identity.application.services

import newspipe.identity.application.ports.{ContentReader, IdentityGroupSink, PointerSource}
import newspipe.identity.domain.models.{ContentHash, IdentityGroup}

final class IdentityGroupingService(source: PointerSource, reader: ContentReader, sink: IdentityGroupSink):
  def runOnce(): Either[String, Int] =
    source.pending().flatMap { pointers =>
      val hashed: List[((String, Long), String)] = pointers.map(_.pointer).distinct.flatMap { pointer =>
        reader.bytes(pointer).toOption.map(bytes => (ContentHash.of(bytes), bytes.length.toLong) -> pointer)
      }
      val grouped: Map[(String, Long), List[String]] = hashed.groupMap { case (key, _) => key } { case (_, pointer) => pointer }
      val groups: List[IdentityGroup] = grouped.toList
        .map { case ((hash, length), members) =>
          val sorted: List[String] = members.sorted
          IdentityGroup(hash, length, sorted.head, sorted)
        }
        .sortBy(_.contentHash)
      sink.merge(groups)
    }
