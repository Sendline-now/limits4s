# Runtimes

[Guides](README.md) · [Stores](stores.md) · [Compatibility](../COMPATIBILITY.md)

Choose one runtime module alongside `limits4s-lettuce`. Pass UTF-8 string commands from a live connection.
The same `Effect` import works with in-memory stores. The connection belongs to your application.

## cats-effect

`limits4s-cats` supplies an instance for any `Async[F]`. Include `cats-effect` itself to use `IO`.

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

## ZIO

`limits4s-zio` uses `zio.Task`. An existing `zio.redis.Redis` can instead use the
[zio-redis store](stores.md#zio-redis).

```scala
import scala.concurrent.duration.*

import zio.Task
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.zio.ZioInstances.given

object ZioLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Task] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Task](commands, config))
```

## Kyo

`limits4s-kyo` uses `KIO[A]`, an alias for `A < (Async & Abort[Throwable])`. Use Java 25.
Both libraries have a `Check`. Next to `import kyo.*`, add `import limits4s.Check` if you name the type.

```scala
import scala.concurrent.duration.*

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.runtime.kyo.KIO
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.kyo.KyoInstances.given

object KyoLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[KIO] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[KIO](commands, config))
```

## rapid

`limits4s-rapid` uses `rapid.Task`. It runs on Java 17, but there the reply of a slow store can be noticed up to 50 ms
late. Java 21 has no such delay.

```scala
import scala.concurrent.duration.*

import rapid.Task
import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.rapid.RapidInstances.given

object RapidLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Task] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Task](commands, config))
```

## ox

`limits4s-ox` uses `Direct[A]`, which is `Ox ?=> A`. Inside `supervised` a check returns its `Decision`. Use Java 21.

```scala
import scala.concurrent.duration.*

import io.lettuce.core.cluster.api.async.RedisClusterAsyncCommands

import limits4s.*
import limits4s.runtime.ox.Direct
import limits4s.lettuce.{LettuceConfig, LettuceStore}

import limits4s.runtime.ox.OxInstances.given

object OxLettuce:
  def shared(commands: RedisClusterAsyncCommands[String, String]): Limiter[Direct] =
    val config = LettuceConfig.default.withTimeout(300.millis).withKeyEncoding(KeyEncoding.Sha256)
    Limiter(LettuceStore[Direct](commands, config))
```

## Write code for any runtime

`limits4s.Effect` is another name for `bridge4s.AsyncEffect`. A library of your own can take `F[*]: Effect` and leave
the runtime to its users. The instances in the `limits4s` modules are those of `bridge4s`.

To change one operation, for example `sleep` in a test, extend `bridge4s.DelegatingEffect`.

## Errors and cancellation

The instances preserve the cause of a failed future. A timed-out future produces a timeout error.
The limiter applies its failure policy to store errors. A defect in ZIO, such as `ZIO.die` or an exception thrown
inside `map`, is not a store error: a store of your own that dies fails the check under either policy. Canceling a fiber during a call produces no
fallback decision. A command that already reached the server may still complete.
