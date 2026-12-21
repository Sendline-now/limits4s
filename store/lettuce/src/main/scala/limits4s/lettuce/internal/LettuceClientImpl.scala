package limits4s.lettuce.internal

import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters.*
import scala.concurrent.duration.FiniteDuration

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands
import io.lettuce.core.{RedisFuture, RedisNoScriptException, ScriptOutputType}

import limits4s.Effect
import limits4s.script.ScriptClient

private[limits4s] final class LettuceClientImpl[F[*]](commands: RedisClusterAsyncCommands[String, String], timeout: FiniteDuration)(using F: Effect[F])
    extends ScriptClient[F]:
  private type Reply = java.util.List[?]

  private def timed[A](call: => RedisFuture[A]): F[A] =
    F.fromCompletableFuture(call.toCompletableFuture.orTimeout(timeout.toNanos, TimeUnit.NANOSECONDS))

  def evalSha(digest: String, keys: Vector[String], args: Vector[String]): F[Option[Vector[Long]]] =
    val reply = timed(commands.evalsha[Reply](digest, ScriptOutputType.MULTI, keys.toArray, args*))
    F.handleErrorWith(F.map(reply)(list => Option(integers(list)))) { error =>
      if missing(error) then F.pure(None) else F.raiseError(error)
    }

  @scala.annotation.tailrec
  private def missing(error: Throwable): Boolean =
    if error.isInstanceOf[RedisNoScriptException] then true
    else
      Option(error.getCause) match
        case Some(cause) if cause ne error => missing(cause)
        case _                             => false

  def eval(script: String, keys: Vector[String], args: Vector[String]): F[Vector[Long]] =
    F.map(timed(commands.eval[Reply](script, ScriptOutputType.MULTI, keys.toArray, args*)))(integers)

  def delete(key: String): F[Unit] = F.map(timed(commands.del(key)))(_ => ())

  private def integers(reply: Reply): Vector[Long] = reply.asScala.iterator.map {
    case n: java.lang.Long => n.longValue
    case _                 => throw IllegalArgumentException("expected integer script output")
  }.toVector
