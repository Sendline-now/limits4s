# Stores

[Guides](README.md) · [Runtimes](runtimes.md) · [Compatibility](../COMPATIBILITY.md)

[Memory](#memory) · [Lettuce](#lettuce) · [redis4cats](#redis4cats-through-lettuce) · [zio-redis](#zio-redis) · [Other clients](#your-own-scriptclient)

A `Store[F]` decides all checks in one transaction. Construct one `Limiter` from the store.
Reusing a connection leaves its lifetime, reconnect behavior and credentials under application control.

## Memory

`Limiter.inMemory[IO]` owns local state. Use `Store.inMemory[IO]()` to share counters between limiters
with the same prefix in one process. [Getting started](getting-started.md) shows configuration.
The next operation removes expired entries. Memory grows with the number of live keys. A restart clears them.

## Lettuce

Add `limits4s-lettuce` and a [runtime](runtimes.md). Supply `connection.async()` from an open UTF-8 string
connection. This example changes the default 250 ms command timeout and hashes caller keys.

```scala
import scala.concurrent.duration.*

import cats.effect.IO
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.cats.CatsInstances.given

object CatsLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[IO] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[IO](commands, config))
```

The module compiles against `lettuce-core` `6.8.2.RELEASE`. Tests also run the same class files on
`7.9.0.RELEASE`. The server tests use Valkey 8.1.10 and Redis 7.4.12 and 8.2.3.

## redis4cats through Lettuce

With `redis4cats-effects` `2.0.6` use its Lettuce `6.8.2.RELEASE` dependency. Keep the limiter inside `use`.
Do not force Lettuce 7 for this recipe.

```scala
import cats.effect.IO
import dev.profunktor.redis4cats.Redis
import dev.profunktor.redis4cats.effect.Log.NoOp.*

import limits4s.*
import limits4s.lettuce.LettuceStore

import limits4s.runtime.cats.CatsInstances.given

object Redis4Cats:
  def withLimiter[A](uri: String)(run: Limiter[IO] => IO[A]): IO[A] =
    Redis[IO].utf8(uri).use { redis =>
      redis.unsafeSync(identity).flatMap { commands =>
        run(Limiter(LettuceStore[IO](commands)))
      }
    }
```

`unsafeSync` exposes the underlying async command interface to a synchronous function. Here `identity` just
returns the handle. The store runs commands asynchronously. For a connection with another codec, open a
second Lettuce connection with the UTF-8 string codec.

## zio-redis

Add `limits4s-zio` and `limits4s-zio-redis`. Supply your existing `zio.redis.Redis`. The adapter is specific to
`zio.Task`. The tests use `zio-redis` `1.3.3`.

```scala
import zio.Task
import zio.redis.Redis

import limits4s.*
import limits4s.zioredis.ZioRedisStore

import limits4s.runtime.zio.ZioInstances.given

object ZioRedis:
  def shared(redis: Redis): Limiter[Task] = Limiter(ZioRedisStore(redis))
```

`ZioRedisConfig.default` supports `withTimeout`, `withClock` and `withKeyEncoding`, as does `LettuceConfig.default`.
Script calls send explicit UTF-8 string inputs. Reset uses a short deletion script with the same inputs so
a custom `CodecSupplier` cannot change the deletion key.

## Your own ScriptClient

`ScriptStore` in `limits4s-core` owns the script, argument encoding, reply validation and cache fallback.
A new `ScriptClient[F]` needs only three operations. This complete implementation uses Lettuce to illustrate
the transport boundary. The supplied `LettuceStore` already covers that client.

```scala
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
```

- Send the supplied keys and arguments unchanged, in order and in UTF-8. Delete exactly the supplied key.
- `evalSha` returns `None` only for the server's missing-script reply. All other failures fail the effect.
  `ScriptStore` calculates the lowercase hex SHA-1 digest from the script's UTF-8 bytes.
- Receive a flat vector of integers. Fail the effect for any other shape or type. Keep the script, argument
  layout and reply layout opaque. They can change in any release.
- Apply a timeout to each command. `ScriptStore` calls `evalSha` once and, on a miss, `eval` once with
  identical keys and arguments. A restart or `SCRIPT FLUSH` can make the next call take two timeouts.
  Never retry other failures automatically. A timed-out write may have succeeded.
- Pass clock and key encoding through `ScriptConfig.default` when constructing `ScriptStore`.
  Run [the store contract](testing.md) with the same manual clock as the store.

## Operating Valkey and Redis

Use server time in production. The script reads `TIME` and sets an expiry on successful writes.
When tests inject a clock, physical expiry still uses real time and has a one-day minimum.

A timeout ends the wait in the application and does not take back the command. A server that freezes, or a
network that stalls, can deliver and run it later. Its charge then counts from that later moment, whatever the
caller was told: with `OnStoreFailure.Refuse` a caller who was refused ten times during a freeze can come back to
an empty quota, and with `Allow` every request that went through is counted afterwards. Commands a stopped server
never received are not charged, unless your client replays them after reconnecting. `reset` clears such a counter.

A standalone primary can run the entire check in one script. For a cluster, **all keys in one call must share
a slot**. A common hash tag such as `{accounts}` in the prefix can achieve this. It also sends that traffic to
one slot. There is no cross-slot partitioning or failover guarantee.

The default key is `limits4s:<name>:<key>`. Choose a distinct `withKeyPrefix` per application or environment.
`KeyEncoding.Sha256` replaces the last component with a lowercase digest. Predictable keys can still be guessed.
Decision states contain the original key. Their printed form hides it. Keep the `key` field itself out of logs. See [security](../SECURITY.md).
