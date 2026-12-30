package limits4s.script.internal

import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.*

import limits4s.*
import limits4s.internal.Steps
import limits4s.script.{ScriptClient, ScriptConfig, ScriptStore}

private[limits4s] final class ScriptStoreImpl[F[*]](client: ScriptClient[F], config: ScriptConfig)(using F: Effect[F]) extends Store[F]:
  private val lead = AtomicReference(Option.empty[Long])

  private def keyOf(prefix: String, check: Check): String = Store.keyOf(prefix, check, config.keyEncoding)

  def reset(prefix: String, check: Check): F[Unit] = F.suspend(client.delete(keyOf(prefix, check)))

  def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]] = F.suspend {
    val keys = checks.map(keyOf(prefix, _))
    val rows = checks.flatMap(arguments)
    val mode = if consume then "1" else "0"

    def send(known: Option[Long])(command: Vector[String] => F[Option[Vector[Long]]]): F[Option[(Vector[Long], Option[Long])]] =
      F.flatMap(F.monotonic) { sent =>
        F.map(command(Vector(clock, mode, deadline(sent, known)) ++ rows))(_.map { reply =>
          val measured = reply.headOption.map(server => (server + 1) * NanosPerMilli - sent.toNanos)
          measured.foreach(value => lead.set(Some(value)))
          (reply, measured)
        })
      }

    def call(known: Option[Long]): F[(Vector[Long], Option[Long])] =
      F.flatMap(send(known)(client.evalSha(ScriptStore.digest, keys, _))) {
        case Some(reply) => F.pure(reply)
        case None        =>
          F.map(send(known)(args => F.map(client.eval(ScriptStore.script, keys, args))(Some(_))))(_.getOrElse((Vector.empty, None)))
      }

    val answered = F.flatMap(call(lead.get())) { (reply, measured) =>
      if reply.size == 1 then F.map(call(measured))(_._1) else F.pure(reply)
    }
    F.map(answered)(reply => ScriptReply.decode(checks, reply.drop(1), consume))
  }

  private def clock: String = config.clock.fold("server")(source => Steps.millis(source.now).toString)

  private def deadline(sent: FiniteDuration, known: Option[Long]): String =
    val latest = if config.clock.isDefined then None else known
    latest.fold("0")(ahead => ((sent.toNanos + ahead + config.timeout.toNanos) / NanosPerMilli + 1).toString)

  private def arguments(check: Check): Vector[String] =
    val algorithm      = check.limit.algorithm
    val (kind, refill) = algorithm match
      case Algorithm.TokenBucket(_, n, _) => ("t", n)
      case Algorithm.SlidingWindow(_, _)  => ("s", 0)
      case Algorithm.FixedWindow(_, _)    => ("f", 0)
      case Algorithm.FirstHitWindow(_, _) => ("h", 0)
    Vector(kind, algorithm.quota.toString, refill.toString, algorithm.period.toMillis.toString, check.cost.toString)

private val NanosPerMilli = 1000000L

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
