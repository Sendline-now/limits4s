# Stores

[Guides](README.md) · [Runtimes](runtimes.md) · [Compatibility](../COMPATIBILITY.md)

[Memory](#memory) · [Lettuce](#lettuce) · [redis4cats](#redis4cats-through-lettuce) · [zio-redis](#zio-redis) · [Other clients](#your-own-scriptclient)

A `Store[F]` decides all checks in one transaction. Construct one `Limiter` from the store.
Reusing a connection leaves its lifetime, reconnect behavior and credentials under application control.

## Memory

`Limiter.inMemory[IO]` owns local state. Use `Store.inMemory[IO]()` to share counters between limiters
with the same prefix in one process. [Getting started](getting-started.md) shows configuration.
The next operation removes expired entries. Memory grows with the number of live keys, about 260 bytes each for keys
of 25 characters, so a million callers take about 260 MB. A restart clears them.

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

**Set the client to reject commands while it is disconnected.** By default Lettuce queues them. During an outage
every check then waits for its whole timeout, and the timed-out commands stay in the queue until the connection
returns, one for each check. Turn the queue off on the connection the limiter uses:

```java
client.setOptions(ClientOptions.builder()
    .disconnectedBehavior(ClientOptions.DisconnectedBehavior.REJECT_COMMANDS)
    .build());
```

| With the server stopped | Default options | `REJECT_COMMANDS` |
| --- | --- | --- |
| 8 checks one after another | 2 s | under 1 ms |
| commands kept after 20,008 checks | 20,008 | 0 |
| usable after the server starts | 5 s | 0.25 s |

The table shows the store on its own. A `Limiter` also stops asking [after three timeouts](#a-store-that-keeps-timing-out),
with either setting.

The option applies to the whole client. If the rest of your application relies on the queue, give the limiter a
client of its own.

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
  the same keys and checks. A restart or `SCRIPT FLUSH` can make the next call take two timeouts.
  Never retry other failures automatically. A timed-out write may have succeeded.
- Pass the clock, the key encoding and the timeout through `ScriptConfig.default` when constructing `ScriptStore`. The
  timeout there must equal the one your client applies, 250 ms unless you set it. The script uses it to
  [refuse late commands](#operating-valkey-and-redis).
- Fail a command that ran out of time with `java.util.concurrent.TimeoutException`. It is how the limiter tells a store
  [that keeps timing out](#a-store-that-keeps-timing-out) from one that answers with an error.
- Run [the store contract](testing.md) with the same manual clock as the store.

## Operating Valkey and Redis

Use server time in production. The script reads `TIME` and sets an expiry on successful writes.
When tests inject a clock, physical expiry still uses real time and has a one-day minimum.

### A server that freezes

A timeout ends the wait in the application and does not take back the command. A server that freezes, or a network
that stalls, can deliver the command and run it later. The script then sees that the caller has stopped waiting and
charges nothing. For that, each call carries the time until which it may run, by the server's own clock. The store
learns that clock from the server's replies, so the clocks of the application and the server need not agree.

What this does not cover:

- The first call of a store, before any reply. It carries no time limit.
- A command that ran in time while its reply was lost. It is charged.
- `reset`, which clears the counter whenever it runs.
- A store with an injected clock.

If the server's clock jumps forward, or a failover leads to a server whose clock is ahead, a call can be refused as
late while the caller is still waiting. The store then sends it once more with the corrected time, which costs a
second round trip and can take a second timeout.

### A store that keeps timing out

A server that hangs answers nothing, so every check would wait for its whole timeout. After three timeouts in a row the
limiter leaves the store alone, and the failure policy of each limit answers at once. The next check tries the store
right away, so a short stall, such as a garbage collection in your application, ends the pause within one round trip.
If that check times out too, one check per `timeoutPause` tries again, one second by default. The first reply of the
store ends the pause. `LimiterConfig` sets the pause with `withTimeoutPause`; `Duration.Zero` turns it off.

- After the store is back, checks can be decided without it for up to one more pause.
- Checks that wait at the same time count as one timeout. The next one counts only if its check started after the
  previous timeout, so a single short stall under load does not start a pause.
- Only a `TimeoutException` counts. An error that arrives at once costs no time, and an error reply shows that the
  server answers, so a check with a broken key does not switch off the other limits.
- `reset` always goes to the store, during a pause too.
- Each `Limiter` keeps its own count. Share one limiter between the parts of an application that use the same store.

### Clusters, keys and errors

A standalone primary can run the entire check in one script. For a cluster, **all keys in one call must share
a slot**. A common hash tag such as `{accounts}` in the prefix can achieve this. It also sends that traffic to
one slot. There is no cross-slot partitioning or failover guarantee.

The default key is `limits4s:<name>:<window>:<key>`, for example `limits4s:sign-in:s900000:reader`. The third part
is the algorithm and its period in milliseconds, so a limit whose [period changes](limits-and-algorithms.md#change-a-limit)
gets a counter of its own. Choose a distinct `withKeyPrefix` per application or environment.
Keys under the prefix belong to the library. A string there that the script cannot read, such as a counter left by
other code, counts as an empty state and is overwritten by the next successful charge. A key of another type, such
as a hash, fails the check, and the failure policy applies.

A store that answers with an error every time, for example because the user has no permission to run scripts or the
keys of a call belong to different slots, looks like an outage. With the default policy every request is then allowed.
Call `attempt` once at startup and look at `storeUnavailable`, or watch `StoreError` through an observer.
`KeyEncoding.Sha256` replaces the last component with a lowercase digest. Predictable keys can still be guessed.
Decision states contain the original key. Their printed form hides it. Keep the `key` field itself out of logs. See [security](../SECURITY.md).
