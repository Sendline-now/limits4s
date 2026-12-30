package limits4s

import scala.concurrent.duration.FiniteDuration

enum RefusalReason:
  case OverLimit, StoreUnavailable

final case class LimitState private[limits4s] (
    limit: Limit,
    key: String,
    cost: Int,
    remaining: Option[Int],
    resetAfter: Option[FiniteDuration],
):
  override def toString: String = s"LimitState($limit, key=<redacted>, cost=$cost, remaining=$remaining, resetAfter=$resetAfter)"

enum Decision:
  case Allowed(override val states: Vector[LimitState], storeUnavailable: Boolean)
  case Refused(override val states: Vector[LimitState], blocker: LimitState, retryAfter: FiniteDuration, reason: RefusalReason)

  def states: Vector[LimitState]
