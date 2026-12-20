package newspipe.identity.domain.models

final case class PointerRow(pointer: String, feedUrl: String)

final case class IdentityGroup(contentHash: String, contentLength: Long, representative: String, members: List[String])

object ContentHash:
  def of(bytes: Array[Byte]): String =
    val digest: Array[Byte] = java.security.MessageDigest.getInstance("SHA-256").digest(bytes)
    digest.map(byte => f"${byte & 0xff}%02x").mkString
