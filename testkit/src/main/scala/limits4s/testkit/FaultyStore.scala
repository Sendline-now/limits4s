package limits4s.testkit

import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.{CompletableFuture, TimeUnit}

import scala.concurrent.duration.*

import limits4s.*

final class FaultyStore[F[*]](underlying: Store[F])(using F: Effect[F]) extends Store[F]:
  private enum Mode:
    case Healthy
    case Failed(error: Throwable)
    case Stalled(timeout: FiniteDuration)

  private val mode = AtomicReference[Mode](Mode.Healthy)

  def fail(error: Throwable): Unit                      = mode.set(Mode.Failed(error))
  def stall(timeout: FiniteDuration = 250.millis): Unit = mode.set(Mode.Stalled(timeout))
  def recover(): Unit                                   = mode.set(Mode.Healthy)

  def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]] = run(underlying.evaluate(prefix, checks, consume))
  def reset(prefix: String, check: Check): F[Unit]                                               = run(underlying.reset(prefix, check))

  private def run[A](action: => F[A]): F[A] = F.suspend {
    mode.get() match
      case Mode.Healthy          => action
      case Mode.Failed(error)    => F.raiseError(error)
      case Mode.Stalled(timeout) => F.fromCompletableFuture(CompletableFuture[A]().orTimeout(timeout.toNanos, TimeUnit.NANOSECONDS))
  }
