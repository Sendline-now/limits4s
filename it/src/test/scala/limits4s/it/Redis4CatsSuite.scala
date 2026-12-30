package limits4s.it

import scala.concurrent.duration.*

import cats.effect.IO
import dev.profunktor.redis4cats.Redis
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import testkit4s.testcontainers.ValkeyContainer
import cats.effect.testing.scalatest.AsyncIOSpec
import testkit4s.framework.scalatest.ServiceSuite
import dev.profunktor.redis4cats.effect.Log.NoOp.*

import limits4s.*
import limits4s.lettuce.{LettuceConfig, LettuceStore}
import limits4s.testkit.{ManualClock, StoreConformance}

import limits4s.runtime.cats.CatsInstances.given

final class Redis4CatsSuite extends AsyncWordSpec, AsyncIOSpec, Matchers, ServiceSuite:
  private val server = service(ValkeyContainer.default)

  "A UTF-8 redis4cats connection" should {
    "pass the full store contract and remain usable across Lettuce operations" in {
      Redis[IO].utf8(server().uri).use { redis =>
        val clock = ManualClock()
        val check = Limit.fixedWindow("letters", 1, 1.hour).forKey("a")
        for
          _        <- redis.set("probe", "before")
          before   <- redis.get("probe")
          commands <- redis.unsafeSync(identity)
          store     = LettuceStore[IO](commands, LettuceConfig.default.withClock(clock))
          failures <- new StoreConformance(store, clock).run
          _        <- Limiter(store).attempt(check)
          key      <- redis.get("limits4s:letters:f3600000:a")
          _        <- redis.set("probe", "after")
          after    <- redis.get("probe")
        yield
          failures shouldBe empty
          before shouldBe Some("before")
          after shouldBe Some("after")
          key shouldBe defined
      }
    }
  }
