package limits4s

import scala.concurrent.duration.FiniteDuration

enum RefusalReason:
  case OverLimit, StoreUnavailable

final case class LimitState(limit: Limit, key: String, remaining: Option[Int], resetAfter: Option[FiniteDuration]):
  override def toString: String = s"LimitState($limit, key=<redacted>, remaining=$remaining, resetAfter=$resetAfter)"

enum Decision:
  case Allowed(override val states: Vector[LimitState], storeUnavailable: Boolean)
  case Refused(override val states: Vector[LimitState], limit: Limit, retryAfter: FiniteDuration, reason: RefusalReason)

  def states: Vector[LimitState]
