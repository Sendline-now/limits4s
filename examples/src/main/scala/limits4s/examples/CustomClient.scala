package limits4s.examples

import java.util.concurrent.TimeUnit

import scala.jdk.CollectionConverters.*

import cats.effect.IO
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands
import io.lettuce.core.{RedisFuture, RedisNoScriptException, ScriptOutputType}

import limits4s.Limiter
import limits4s.script.{ScriptClient, ScriptStore}

import limits4s.runtime.cats.CatsInstances.given

final class CustomClient(commands: RedisClusterAsyncCommands[String, String]) extends ScriptClient[IO]:
  private type Reply = java.util.List[?]

  private def run[A](call: => RedisFuture[A]): IO[A] =
    IO.fromCompletableFuture(IO(call.toCompletableFuture.orTimeout(250, TimeUnit.MILLISECONDS)))

  private def decode(reply: Reply): Vector[Long] =
    reply.asScala.iterator.map {
      case n: java.lang.Long => n.longValue
      case _                 => throw new IllegalArgumentException("expected an integer")
    }.toVector

  @scala.annotation.tailrec
  private def missing(error: Throwable): Boolean =
    if error.isInstanceOf[RedisNoScriptException] then true
    else
      Option(error.getCause) match
        case Some(cause) if cause ne error => missing(cause)
        case _                             => false

  def evalSha(digest: String, keys: Vector[String], args: Vector[String]): IO[Option[Vector[Long]]] =
    run(commands.evalsha[Reply](digest, ScriptOutputType.MULTI, keys.toArray, args*))
      .map(reply => Option(decode(reply)))
      .recover { case error if missing(error) => None }

  def eval(script: String, keys: Vector[String], args: Vector[String]): IO[Vector[Long]] =
    run(commands.eval[Reply](script, ScriptOutputType.MULTI, keys.toArray, args*)).map(decode)

  def delete(key: String): IO[Unit] = run(commands.del(key)).void

object CustomClient:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[IO] =
    Limiter(ScriptStore(new CustomClient(commands)))
