package newspipe.tosilver.domain.models

final case class IdentityGroup(contentHash: String, contentLength: Long, representative: String, members: List[String])

final case class SilverContent(contentId: String, pointer: String, contentLength: Long, memberCount: Int)
