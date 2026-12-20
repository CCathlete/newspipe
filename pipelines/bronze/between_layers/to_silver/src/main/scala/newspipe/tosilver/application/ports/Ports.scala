package newspipe.tosilver.application.ports

import newspipe.tosilver.domain.models.{IdentityGroup, SilverContent}

trait IdentityGroupSource:
  def groups(): Either[String, List[IdentityGroup]]

trait ContentTableSink:
  def merge(contents: List[SilverContent]): Either[String, Int]
