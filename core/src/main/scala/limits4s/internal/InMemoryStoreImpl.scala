package limits4s.internal

import scala.collection.mutable
import scala.concurrent.duration.Duration

import limits4s.*

private[limits4s] final class InMemoryStoreImpl[F[*]](clock: Clock, encoding: KeyEncoding)(using F: Effect[F]) extends Store[F]:
  private val entries = mutable.HashMap.empty[String, (Steps.Entry, Long)]
  private val expiry  = new ExpiryIndex

  private def keyOf(prefix: String, check: Check): String = s"$prefix:${check.limit.name}:${encoding.encode(check.key)}"

  private def remove(key: String): Unit =
    entries.remove(key).foreach { (_, time) => expiry.remove(time, key) }

  private def transaction[A](f: Long => A): A = synchronized {
    val now = Steps.millis(clock.now)
    expiry.expire(now)(key => entries.remove(key): Unit)
    f(now)
  }

  private[limits4s] def size: Int = transaction(_ => entries.size)

  def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]] = F.delay {
    transaction { now =>
      val steps   = checks.map { check =>
        val key = keyOf(prefix, check)
        key -> Steps(entries.get(key).map(_._1), now, check)
      }
      val allowed = steps.forall(_._2.before.retryAfter == Duration.Zero)
      if allowed && consume
      then
        steps.foreach { (key, step) =>
          remove(key)
          val time = now + step.after.resetAfter.toMillis
          entries.update(key, step.next -> time)
          expiry.add(time, key)
        }
      steps.map { (_, step) => if allowed && consume then step.after else step.before }
    }
  }

  def reset(prefix: String, check: Check): F[Unit] = F.delay(transaction(_ => remove(keyOf(prefix, check))))
