package limits4s

import scala.concurrent.duration.*

enum HeaderStyle:
  case Legacy, Structured

object RateLimitHeaders:
  def of(decision: Decision, style: HeaderStyle = HeaderStyle.Legacy): List[(String, String)] =
    val retry   = decision match
      case refused: Decision.Refused => Some(seconds(refused.retryAfter))
      case _                         => None
    val known   = decision.states.filter(state => state.remaining.isDefined && state.resetAfter.isDefined)
    val closest = decision match
      case refused: Decision.Refused => known.filter(_.limit == refused.limit)
      case _                         => known
    val headers = closest.minByOption(_.remaining).toList.flatMap { state =>
      val remaining = state.remaining.get
      val reset     = seconds(state.resetAfter.get)
      style match
        case HeaderStyle.Legacy     =>
          List("RateLimit-Limit" -> state.limit.algorithm.quota.toString, "RateLimit-Remaining" -> remaining.toString, "RateLimit-Reset" -> reset.toString)
        case HeaderStyle.Structured =>
          val policies  = (state +: known).distinctBy(_.limit.name.toLowerCase(java.util.Locale.ROOT)).map { item =>
            val algorithm = item.limit.algorithm
            val window    = algorithm match
              case Algorithm.TokenBucket(capacity, refill, per) => ((BigInt(capacity) * per.toMillis + refill - 1) / refill).toLong.millis
              case _                                            => algorithm.period
            s""""${item.limit.name}";q=${algorithm.quota};w=${seconds(window)}"""
          }
          val available = s""""${state.limit.name}";a=$remaining;w=${retry.getOrElse(reset)}"""
          List("RateLimit" -> available, "RateLimit-Policy" -> policies.mkString(", "))
    }
    headers ++ retry.map(value => "Retry-After" -> value.toString)

  private def seconds(duration: FiniteDuration): Long =
    val nanos = duration.toNanos
    if nanos <= 0 then 0L else (nanos - 1) / 1000000000L + 1
