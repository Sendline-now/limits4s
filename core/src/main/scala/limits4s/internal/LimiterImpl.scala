package limits4s.internal

import java.util.concurrent.TimeoutException

import scala.concurrent.duration.*

import limits4s.*

private[limits4s] final class LimiterImpl[F[*]](store: Store[F], config: LimiterConfig[F])(using F: Effect[F]) extends Limiter[F]:
  private val prefix   = config.keyPrefix
  private val observer = config.observer
  private val pause    = StorePause(config.timeoutPause)

  def attempt(first: Check, others: Check*): F[Decision] = evaluate(first +: others.toVector, consume = true)
  def attemptAll(checks: Iterable[Check]): F[Decision]   = F.suspend(decide(checks.toVector, consume = true))
  def peek(first: Check, others: Check*): F[Decision]    = evaluate(first +: others.toVector, consume = false)
  def peekAll(checks: Iterable[Check]): F[Decision]      = F.suspend(decide(checks.toVector, consume = false))

  def reset(check: Check): F[Unit] =
    observe(Operation.Reset, Vector(check.limit.name))(noting(pause.round)(store.reset(prefix, check)))(F.raiseError)

  def await(atMost: FiniteDuration)(first: Check, others: Check*): F[Decision] = awaitAll(atMost)(first +: others)

  def awaitAll(atMost: FiniteDuration)(checks: Iterable[Check]): F[Decision] = F.suspend {
    require(atMost >= Duration.Zero, "atMost must be non-negative")
    val all = checks.toVector
    F.flatMap(F.monotonic) { start =>
      def loop(budget: FiniteDuration): F[Decision] =
        F.flatMap(decide(all, consume = true)) {
          case refusal @ Decision.Refused(_, _, retry, RefusalReason.OverLimit) =>
            F.flatMap(F.monotonic) { now =>
              val elapsed = (now.toNanos - start.toNanos).max(0L).nanos
              if retry > budget || elapsed > atMost - retry
              then F.pure(refusal)
              else F.flatMap(F.sleep(retry))(_ => loop(budget - retry))
            }
          case decision                                                         => F.pure(decision)
        }

      loop(atMost)
    }
  }

  private def decide(checks: Vector[Check], consume: Boolean): F[Decision] =
    if checks.isEmpty
    then F.pure(Decision.Allowed(Vector.empty, storeUnavailable = false))
    else evaluate(checks, consume)

  private def evaluate(checks: Vector[Check], consume: Boolean): F[Decision] = F.suspend {
    require(checks.distinctBy(c => (c.limit.name, c.key)).size == checks.size, "each limit name and key must be unique in a call")
    val names = checks.map(_.limit.name).distinct
    val op    = if consume then Operation.Attempt else Operation.Peek

    def ask(round: Long): F[Decision] = observe(op, names) {
      F.map(noting(round)(store.evaluate(prefix, checks, consume))) { values =>
        require(values.size == checks.size, "missing store results")
        val states             = checks.zip(values).map { (check, value) =>
          LimitState(check.limit, check.key, check.cost, Some(value.remaining), Some(value.resetAfter))
        }
        val (blocker, longest) = states.zip(values).maxBy(_._2.retryAfter)
        if longest.retryAfter > Duration.Zero
        then Decision.Refused(states, blocker, longest.retryAfter, RefusalReason.OverLimit)
        else Decision.Allowed(states, storeUnavailable = false)
      }
    }(_ => F.pure(undecided(checks)))

    val result = pause.up match
      case Some(round) => ask(round)
      case None        => F.flatMap(F.monotonic)(now => pause.enter(now).fold(F.pure(undecided(checks)))(ask))

    if observer.isEmpty then result
    else
      F.flatMap(result) { decision =>
        val events = decision match
          case Decision.Allowed(_, false)                                      => names.map(LimiterEvent.Allowed(op, _))
          case Decision.Allowed(_, true)                                       => names.map(LimiterEvent.AllowedOnFailure(op, _))
          case Decision.Refused(_, blocker, _, RefusalReason.OverLimit)        => Vector(LimiterEvent.Refused(op, blocker.limit.name))
          case Decision.Refused(_, blocker, _, RefusalReason.StoreUnavailable) => Vector(LimiterEvent.RefusedOnFailure(op, blocker.limit.name))
        F.map(events.foldLeft(F.pure(()))((acc, event) => F.flatMap(acc)(_ => emit(event))))(_ => decision)
      }
  }
  end evaluate

  private def undecided(checks: Vector[Check]): Decision =
    val states = checks.map(c => LimitState(c.limit, c.key, c.cost, None, None))
    states.find(_.limit.failurePolicy == OnStoreFailure.Refuse) match
      case Some(closed) => Decision.Refused(states, closed, config.failureRetryAfter, RefusalReason.StoreUnavailable)
      case None         => Decision.Allowed(states, storeUnavailable = true)

  private def noting[A](round: Long)(call: => F[A]): F[A] =
    val answered = F.map(F.suspend(call)) { value =>
      pause.answered(round)
      value
    }
    F.handleErrorWith(answered) { error =>
      F.suspend {
        if error.isInstanceOf[TimeoutException] then pause.timedOut(round) else pause.answered(round)
        F.raiseError(error)
      }
    }

  private def observe[A](op: Operation, names: Vector[String])(call: => F[A])(recover: Throwable => F[A]): F[A] =
    if observer.isEmpty then F.handleErrorWith(F.suspend(call))(recover)
    else
      F.flatMap(F.monotonic) { start =>
        def duration: F[Unit] = F.flatMap(F.monotonic) { now =>
          emit(LimiterEvent.StoreDuration(op, (now.toNanos - start.toNanos).max(0L).nanos))
        }
        F.handleErrorWith(F.flatMap(F.suspend(call))(value => F.map(duration)(_ => value))) { error =>
          F.flatMap(duration)(_ => F.flatMap(emit(LimiterEvent.StoreError(op, names, error)))(_ => recover(error)))
        }
      }

  private def emit(event: LimiterEvent): F[Unit] = observer match
    case None         => F.pure(())
    case Some(target) => F.handleErrorWith(F.suspend(target.onEvent(event)))(_ => F.pure(()))
