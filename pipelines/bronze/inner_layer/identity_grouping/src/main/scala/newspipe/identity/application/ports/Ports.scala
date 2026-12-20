package newspipe.identity.application.ports

import newspipe.identity.domain.models.{IdentityGroup, PointerRow}

trait PointerSource:
  def pending(): Either[String, List[PointerRow]]

trait ContentReader:
  def bytes(pointer: String): Either[String, Array[Byte]]

trait IdentityGroupSink:
  def merge(groups: List[IdentityGroup]): Either[String, Int]
