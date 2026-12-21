package limits4s.examples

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
