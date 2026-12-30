package limits4s.it

import scala.concurrent.duration.*

import cats.effect.IO
import cats.syntax.all.*
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import testkit4s.testcontainers.ValkeyContainer
import cats.effect.testing.scalatest.AsyncIOSpec
import testkit4s.framework.scalatest.ServiceSuite

import limits4s.*
import limits4s.testkit.{FaultyStore, ManualClock}
import limits4s.lettuce.{LettuceConfig, LettuceStore}
import limits4s.zioredis.{ZioRedisConfig, ZioRedisStore}

import limits4s.runtime.zio.ZioInstances.given
import limits4s.runtime.cats.CatsInstances.given

final class ComparisonSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, ServiceSuite:
  private val server = service(ValkeyContainer.default)

  "The comparison scenarios" should {
    "give the same decisions, balances, recovery times and errors in memory and on Valkey" in {
      (Servers.connect(server()), Servers.zioConnection(server())).tupled.use { (conn, redis) =>
        val clock    = ManualClock()
        val valkey   = LettuceStore[IO](conn.async(), LettuceConfig.default.withClock(clock))
        val zioStore = ZioRedisStore(redis, ZioRedisConfig.default.withClock(clock))
        val adapter  = new Store[IO]:
          def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): IO[Vector[Store.Result]] =
            Servers.run(zioStore.evaluate(prefix + "-zio", checks, consume))
          def reset(prefix: String, check: Check): IO[Unit]                                               = Servers.run(zioStore.reset(prefix + "-zio", check))
        for
          local  <- scenarios(Store.inMemory[IO](clock), clock)
          remote <- scenarios(valkey, clock)
          third  <- scenarios(adapter, clock)
          _      <- IO {
                      local.lazyZip(remote).lazyZip(third).foreach { (left, right, other) =>
                        println(left.replace("{store}", "memory"))
                        println(right.replace("{store}", "lettuce"))
                        println(other.replace("{store}", "zio-redis"))
                      }
                    }
        yield
          local.size shouldBe 38
          remote shouldBe local
          third shouldBe local
      }
    }
  }

  private def scenarios(store: Store[IO], clock: ManualClock): IO[List[String]] =
    val faults  = FaultyStore(store)
    val limiter = Limiter(faults, LimiterConfig.default[IO].withKeyPrefix("comparison"))
    val tokens  = Limit.tokenBucket("tokens", 10, 10, 10.seconds)
    val sliding = Limit.slidingWindow("sliding", 10, 60.seconds)
    val fixed   = Limit.fixedWindow("fixed", 10, 60.seconds)
    val first   = Limit.firstHitWindow("first", 10, 60.seconds)
    val letters = Limit.slidingWindow("letters", 5, 1.hour)
    val callers = Limit.slidingWindow("callers", 30, 1.hour)
    val address = letters.forKey("a")
    val caller  = callers.forKey("c")
    val open    = Limit.tokenBucket("open", 1, 1, 1.second).forKey("k")
    val closed  = Limit.tokenBucket("closed", 1, 1, 1.second).onStoreFailure(OnStoreFailure.Refuse).forKey("k")

    def step(id: String, time: Long, action: IO[Decision]): IO[String] =
      IO(clock.set(ManualClock.Epoch.plusMillis(time))) *> action.map { decision =>
        val balances = decision.states.map { state =>
          val remaining = state.remaining.fold("unknown")(_.toString)
          s"${state.limit.name}=$remaining"
        }.mkString(",")
        val text     = decision match
          case Decision.Allowed(_, false)                  => s"allowed $balances"
          case Decision.Allowed(_, true)                   => s"allowed $balances reason=StoreUnavailable"
          case Decision.Refused(_, blocker, retry, reason) => s"refused $balances blocker=${blocker.limit.name} retryAfterMs=${retry.toMillis} reason=$reason"
        val outage   = decision.states.forall(_.remaining.isEmpty)
        assert(outage == id.startsWith("E"), s"$id $text")
        s"$id {store} $text"
      }

    def single(id: String, time: Long, limit: Limit, cost: Int = 1, peek: Boolean = false): IO[String] =
      val check = limit.forKey("k", cost)
      step(id, time, if peek then limiter.peek(check) else limiter.attempt(check))

    List(
      single("A1", 0, tokens, 10),
      single("A2", 0, tokens),
      single("A3", 999, tokens),
      single("A4", 1000, tokens),
      single("A5", 6000, tokens, peek = true),
      single("A6", 6000, tokens, 6),
      single("A7", 60000, tokens, peek = true),
      single("B1", 0, sliding, 10),
      single("B2", 0, sliding),
      single("B3", 59999, sliding),
      single("B4", 60000, sliding),
      single("B5", 90000, sliding, peek = true),
      single("B6", 90000, sliding, 5),
      single("B7", 120000, sliding, peek = true),
      single("B8", 180000, sliding, peek = true),
      single("C1", 30000, fixed, 10),
      single("C2", 30000, fixed),
      single("C3", 59999, fixed),
      single("C4", 60000, fixed, 10),
      single("C5", 90000, fixed),
      single("F1", 30000, first, 4),
      single("F2", 59999, first, 6),
      single("F3", 60000, first),
      single("F4", 89999, first),
      single("F5", 90000, first, 10),
      step("D1", 0, limiter.attempt(address, caller)),
      step("D2", 0, limiter.attempt(address, caller)),
      step("D3", 0, limiter.attempt(address, caller)),
      step("D4", 0, limiter.attempt(address, caller)),
      step("D5", 0, limiter.attempt(address, caller)),
      step("D6", 0, limiter.attempt(address, caller)),
      step("D7", 0, limiter.peek(caller)),
      step("D8", 0, limiter.attempt(letters.forKey("b"), caller)),
      step("D9", 0, limiter.reset(address) *> limiter.peek(address)),
      IO(faults.fail(IllegalStateException("offline"))) *> step("E1", 0, limiter.attempt(open)),
      step("E2", 0, limiter.attempt(closed)),
      step("E3", 0, limiter.attempt(open, closed)),
      limiter.reset(open).attempt.map { result =>
        assert(result.isLeft)
        s"E4 {store} reset failed=${result.isLeft}"
      },
    ).sequence
  end scenarios
end ComparisonSpec
