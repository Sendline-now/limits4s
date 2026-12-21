package limits4s

import scala.concurrent.duration.FiniteDuration

enum Operation:
  case Attempt, Peek, Reset

enum LimiterEvent:
  def operation: Operation
  case Allowed(override val operation: Operation, name: String)
  case Refused(override val operation: Operation, name: String)
  case AllowedOnFailure(override val operation: Operation, name: String)
  case RefusedOnFailure(override val operation: Operation, name: String)
  case StoreError(override val operation: Operation, names: Vector[String], error: Throwable)
  case StoreDuration(override val operation: Operation, duration: FiniteDuration)

trait LimiterObserver[F[*]]:
  def onEvent(event: LimiterEvent): F[Unit]

object LimiterObserver:
  def apply[F[*]](f: LimiterEvent => F[Unit]): LimiterObserver[F] = event => f(event)
