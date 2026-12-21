package limits4s.zioredis.internal

import java.util.concurrent.TimeoutException

import scala.concurrent.duration.FiniteDuration

import zio.{Chunk, Duration, Task}
import zio.redis.{Input, Output, Redis, RedisError}

import limits4s.script.ScriptClient

private[limits4s] final class ZioRedisClientImpl(redis: Redis, timeout: FiniteDuration) extends ScriptClient[Task]:
  private given stringInput: Input[String]       = Input.StringInput
  private given integerList: Output[Chunk[Long]] = Output.ChunkOutput(Output.LongOutput)

  private def timed[A](command: Task[A]): Task[A] =
    command.timeoutFail(TimeoutException(s"script command exceeded $timeout"))(Duration.fromScala(timeout))

  def evalSha(digest: String, keys: Vector[String], args: Vector[String]): Task[Option[Vector[Long]]] =
    timed(
      redis
        .evalSha(digest, Chunk.fromIterable(keys), Chunk.fromIterable(args))
        .returning[Chunk[Long]]
        .map(reply => Option(reply.toVector))
        .catchSome { case _: RedisError.NoScript => zio.ZIO.none }
    )

  def eval(script: String, keys: Vector[String], args: Vector[String]): Task[Vector[Long]] =
    timed(redis.eval(script, Chunk.fromIterable(keys), Chunk.fromIterable(args)).returning[Chunk[Long]].map(_.toVector))

  def delete(key: String): Task[Unit] =
    eval("return {redis.call('DEL', KEYS[1])}", Vector(key), Vector.empty).unit
