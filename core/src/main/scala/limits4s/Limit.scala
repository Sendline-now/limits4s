package limits4s

import scala.concurrent.duration.*
import scala.compiletime.asMatchable

enum Algorithm:
  case TokenBucket(capacity: Int, refill: Int, per: FiniteDuration)
  case SlidingWindow(max: Int, per: FiniteDuration)
  case FixedWindow(max: Int, per: FiniteDuration)
  case FirstHitWindow(max: Int, per: FiniteDuration)

  def quota: Int = this match
    case TokenBucket(capacity, _, _) => capacity
    case SlidingWindow(max, _)       => max
    case FixedWindow(max, _)         => max
    case FirstHitWindow(max, _)      => max

  def period: FiniteDuration = this match
    case TokenBucket(_, _, per) => per
    case SlidingWindow(_, per)  => per
    case FixedWindow(_, per)    => per
    case FirstHitWindow(_, per) => per

  private[limits4s] def counter: String = this match
    case TokenBucket(_, refill, per) => s"t$refill/${per.toMillis}"
    case SlidingWindow(_, per)       => s"s${per.toMillis}"
    case FixedWindow(_, per)         => s"f${per.toMillis}"
    case FirstHitWindow(_, per)      => s"h${per.toMillis}"

enum OnStoreFailure:
  case Allow, Refuse

final class Limit private (val name: String, val algorithm: Algorithm, val failurePolicy: OnStoreFailure):
  def onStoreFailure(policy: OnStoreFailure): Limit = new Limit(name, algorithm, policy)
  def forKey(key: String, cost: Int = 1): Check     = Check(this, key, cost)

  override def equals(other: Any): Boolean = other.asMatchable match
    case that: Limit => name == that.name && algorithm == that.algorithm && failurePolicy == that.failurePolicy
    case _           => false

  override def hashCode(): Int  = (name, algorithm, failurePolicy).hashCode
  override def toString: String = s"Limit($name, $algorithm, $failurePolicy)"

object Limit:
  private val MaxMillis = Long.MaxValue / 1000000L

  def apply(name: String, algorithm: Algorithm): Limit =
    require(name.matches("[a-zA-Z0-9._-]{1,128}"), "name must contain 1 to 128 ASCII letters, digits, dots, underscores or hyphens")
    val period     = algorithm.period.toMillis
    require(period > 0 && algorithm.period == period.millis, "per must be a whole number of milliseconds, at least one")
    val normalized = algorithm match
      case Algorithm.TokenBucket(capacity, refill, _) =>
        require(capacity > 0, "capacity must be positive")
        require(refill > 0, "refill must be positive")
        require(BigInt(capacity) * period <= BigInt(MaxMillis) * refill, "capacity * per / refill exceeds the maximum finite duration")
        Algorithm.TokenBucket(capacity, refill, period.millis)
      case Algorithm.SlidingWindow(max, _)            =>
        require(max > 0, "max must be positive")
        require(period <= MaxMillis / 2, "twice per exceeds the maximum finite duration")
        Algorithm.SlidingWindow(max, period.millis)
      case Algorithm.FixedWindow(max, _)              =>
        require(max > 0, "max must be positive")
        Algorithm.FixedWindow(max, period.millis)
      case Algorithm.FirstHitWindow(max, _)           =>
        require(max > 0, "max must be positive")
        Algorithm.FirstHitWindow(max, period.millis)
    new Limit(name, normalized, OnStoreFailure.Allow)

  def tokenBucket(name: String, capacity: Int, refill: Int, per: FiniteDuration): Limit =
    apply(name, Algorithm.TokenBucket(capacity, refill, per))

  def slidingWindow(name: String, max: Int, per: FiniteDuration): Limit  = apply(name, Algorithm.SlidingWindow(max, per))
  def fixedWindow(name: String, max: Int, per: FiniteDuration): Limit    = apply(name, Algorithm.FixedWindow(max, per))
  def firstHitWindow(name: String, max: Int, per: FiniteDuration): Limit = apply(name, Algorithm.FirstHitWindow(max, per))

final class Check private (val limit: Limit, val key: String, val cost: Int):
  override def equals(other: Any): Boolean = other.asMatchable match
    case that: Check => limit == that.limit && key == that.key && cost == that.cost
    case _           => false

  override def hashCode(): Int  = (limit, key, cost).hashCode
  override def toString: String = s"Check($limit, key=<redacted>, cost=$cost)"

object Check:
  private[limits4s] def apply(limit: Limit, key: String, cost: Int): Check =
    require(cost > 0 && cost <= limit.algorithm.quota, "cost must be positive and no larger than the limit")
    new Check(limit, key, cost)
