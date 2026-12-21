package limits4s.script.internal

import scala.concurrent.duration.*

import limits4s.*
import limits4s.internal.Steps
import limits4s.script.{ScriptClient, ScriptConfig, ScriptStore}

private[limits4s] final class ScriptStoreImpl[F[*]](client: ScriptClient[F], config: ScriptConfig)(using F: Effect[F]) extends Store[F]:
  private def keyOf(prefix: String, check: Check): String = s"$prefix:${check.limit.name}:${config.keyEncoding.encode(check.key)}"

  def reset(prefix: String, check: Check): F[Unit] = F.suspend(client.delete(keyOf(prefix, check)))

  def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]] = F.suspend {
    val keys   = checks.map(keyOf(prefix, _))
    val now    = config.clock.fold("server")(clock => Steps.millis(clock.now).toString)
    val args   = Vector(now, if consume then "1" else "0") ++ checks.flatMap(arguments)
    val result = F.flatMap(client.evalSha(ScriptStore.digest, keys, args)) {
      case Some(reply) => F.pure(reply)
      case None        => client.eval(ScriptStore.script, keys, args)
    }
    F.map(result)(reply => ScriptReply.decode(checks, reply, consume))
  }

  private def arguments(check: Check): Vector[String] =
    val algorithm      = check.limit.algorithm
    val (kind, refill) = algorithm match
      case Algorithm.TokenBucket(_, n, _) => ("t", n)
      case Algorithm.SlidingWindow(_, _)  => ("s", 0)
      case Algorithm.FixedWindow(_, _)    => ("f", 0)
    Vector(kind, algorithm.quota.toString, refill.toString, algorithm.period.toMillis.toString, check.cost.toString)

private[limits4s] object ScriptReply:
  def decode(checks: Vector[Check], reply: Vector[Long], consume: Boolean): Vector[Store.Result] =
    require(reply.size == checks.size * 3, "unexpected script reply length")
    require(reply.forall(_ >= 0), "negative integer in script reply")
    val numbers  = reply.iterator
    val results  = checks.map { check =>
      val remaining = numbers.next()
      val reset     = numbers.next().millis
      val retry     = numbers.next().millis
      require(remaining <= check.limit.algorithm.quota && retry <= reset, "inconsistent script reply")
      Store.Result(remaining.toInt, reset, retry)
    }
    val admitted = results.forall(_.retryAfter == Duration.Zero)
    checks.lazyZip(results).foreach { (check, result) =>
      val quota = check.limit.algorithm.quota
      require((result.remaining == quota) == (result.resetAfter == Duration.Zero), "inconsistent reset time")
      if admitted && consume
      then require(result.remaining <= quota - check.cost, "missing debit in script reply")
      else require((result.remaining < check.cost) == (result.retryAfter > Duration.Zero), "inconsistent retry time")
    }
    results
