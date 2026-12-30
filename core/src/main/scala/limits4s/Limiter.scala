package limits4s

import scala.concurrent.duration.*

import limits4s.internal.LimiterImpl

trait Limiter[F[*]]:
  def attempt(first: Check, others: Check*): F[Decision]
  def attemptAll(checks: Iterable[Check]): F[Decision]
  def peek(first: Check, others: Check*): F[Decision]
  def peekAll(checks: Iterable[Check]): F[Decision]
  def reset(check: Check): F[Unit]
  def await(atMost: FiniteDuration)(first: Check, others: Check*): F[Decision]
  def awaitAll(atMost: FiniteDuration)(checks: Iterable[Check]): F[Decision]

final class LimiterConfig[F[*]] private (
    val observer: Option[LimiterObserver[F]],
    val keyPrefix: String,
    val failureRetryAfter: FiniteDuration,
    val timeoutPause: FiniteDuration,
):
  require(keyPrefix.nonEmpty, "keyPrefix must be non-empty")
  require(failureRetryAfter >= Duration.Zero, "failureRetryAfter must be non-negative")
  require(timeoutPause >= Duration.Zero, "timeoutPause must be non-negative")

  def withObserver(value: LimiterObserver[F]): LimiterConfig[F]      = new LimiterConfig(Some(value), keyPrefix, failureRetryAfter, timeoutPause)
  def withKeyPrefix(value: String): LimiterConfig[F]                 = new LimiterConfig(observer, value, failureRetryAfter, timeoutPause)
  def withFailureRetryAfter(value: FiniteDuration): LimiterConfig[F] = new LimiterConfig(observer, keyPrefix, value, timeoutPause)
  def withTimeoutPause(value: FiniteDuration): LimiterConfig[F]      = new LimiterConfig(observer, keyPrefix, failureRetryAfter, value)

object LimiterConfig:
  def default[F[*]]: LimiterConfig[F] = new LimiterConfig(None, "limits4s", 1.second, 1.second)

object Limiter:
  def apply[F[*]: Effect](store: Store[F], config: LimiterConfig[F] = LimiterConfig.default[F]): Limiter[F] = new LimiterImpl(store, config)

  def inMemory[F[*]: Effect]: Limiter[F]                           = inMemory(TimeSource.system)
  def inMemory[F[*]: Effect](clock: TimeSource): Limiter[F]        = apply(Store.inMemory[F](clock))
  def inMemory[F[*]: Effect](config: LimiterConfig[F]): Limiter[F] = apply(Store.inMemory[F](), config)
