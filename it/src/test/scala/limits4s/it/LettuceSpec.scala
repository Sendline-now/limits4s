package limits4s.it

import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}

import scala.concurrent.duration.*

import cats.effect.IO
import cats.syntax.all.*
import org.scalatest.Assertion
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import testkit4s.framework.scalatest.ServiceSuite
import testkit4s.testcontainers.{Valkey, ValkeyContainer}

import limits4s.*
import limits4s.lettuce.internal.LettuceClientImpl
import limits4s.script.{ScriptClient, ScriptStore}
import limits4s.lettuce.{LettuceConfig, LettuceStore}
import limits4s.testkit.{ManualClock, StoreConformance}

import limits4s.runtime.cats.CatsInstances.given

final class LettuceSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, ServiceSuite:
  private val valkey = service(ValkeyContainer.default)
  private val redis  = service(Servers.redis)
  private val redis8 = service(Servers.redis8)

  private def conformance(server: Valkey): IO[Assertion] =
    Servers.connect(server).use { conn =>
      val clock = ManualClock()
      val store = LettuceStore[IO](conn.async(), LettuceConfig.default.withClock(clock))
      new StoreConformance(store, clock).run.map(_ shouldBe empty)
    }

  private def serverTime(server: Valkey): IO[Assertion] = Servers.connect(server).use { conn =>
    val config  = LettuceConfig.default.withKeyEncoding(KeyEncoding.Sha256)
    val limiter = Limiter(LettuceStore[IO](conn.async(), config), LimiterConfig.default[IO].withKeyPrefix("server"))
    val check   = Limit.tokenBucket("requests", 1, 1, 1.minute).forKey("private@example.org")
    val key     = s"server:requests:t1/60000:${KeyEncoding.Sha256.encode(check.key)}"
    for
      first  <- limiter.attempt(check)
      denied <- limiter.attempt(check)
      ttl    <- IO.blocking(conn.sync().pttl(key))
      plain  <- IO.blocking(conn.sync().exists(s"server:requests:t1/60000:${check.key}"))
      _      <- limiter.reset(check)
      exists <- IO.blocking(conn.sync().exists(key))
    yield
      first shouldBe Decision.Allowed(Vector(LimitState(check.limit, check.key, 1, Some(0), Some(1.minute))), false)
      denied match
        case Decision.Refused(_, _, retry, RefusalReason.OverLimit) => retry should (be > Duration.Zero and be <= 1.minute)
        case other                                                  => fail(other.toString)
      ttl.longValue should (be > 0L and be <= 60000L)
      plain.longValue shouldBe 0L
      exists.longValue shouldBe 0L
  }

  private def busy(server: Valkey): IO[Assertion] =
    (Servers.connect(server), Servers.connect(server)).tupled.use { (conn, other) =>
      val limiter = Limiter(LettuceStore[IO](conn.async(), LettuceConfig.default.withTimeout(100.millis)))
      val check   = Limit.firstHitWindow("busy", 10, 1.day).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
      val block   = "local start = os.clock() while os.clock() - start < 1 do end return 1"
      for
        _       <- limiter.attempt(check)
        busy    <- IO.blocking(other.sync().eval[Long](block, io.lettuce.core.ScriptOutputType.INTEGER)).start
        _       <- IO.sleep(200.millis)
        refused <- limiter.attempt(check).replicateA(3)
        _       <- busy.joinWithNever
        after   <- limiter.peek(check)
        charged <- limiter.attempt(check)
      yield
        refused.foreach(_ should matchPattern { case Decision.Refused(_, _, _, RefusalReason.StoreUnavailable) => })
        after.states.head.remaining shouldBe Some(9)
        charged.states.head.remaining shouldBe Some(8)
    }

  "The Lua script" should {
    "pass the same store contract on Valkey 8" in conformance(valkey())
    "pass the same store contract on Redis 7" in conformance(redis())
    "pass the same store contract on Redis 8" in conformance(redis8())
    "use Redis 8 time and expire the hashed key without storing the plain address" in serverTime(redis8())
    "verify the running Lettuce line and Redis 8 Lua interpreter" in {
      Servers.connect(redis8()).use { conn =>
        IO.blocking {
          val version = sys.env.getOrElse("LIMITS4S_LETTUCE", "6.8.2.RELEASE")
          classOf[io.lettuce.core.RedisClient].getProtectionDomain.getCodeSource.getLocation.toString should include(s"lettuce-core-$version")
          conn.sync().eval[String]("return _VERSION", io.lettuce.core.ScriptOutputType.VALUE) shouldBe "Lua 5.1"
        }
      }
    }

    "use Valkey time and expire the hashed key without storing the plain address" in serverTime(valkey())
    "use Redis time and expire the hashed key without storing the plain address" in serverTime(redis())

    "admit exactly the quota across concurrent fibers on two independent connections" in {
      (Servers.connect(valkey()), Servers.connect(valkey())).tupled.use { (one, two) =>
        val config   = LettuceConfig.default.withClock(ManualClock()).withTimeout(5.seconds)
        val first    = Limiter(LettuceStore[IO](one.async(), config))
        val second   = Limiter(LettuceStore[IO](two.async(), config))
        val check    = Limit.fixedWindow("concurrent", 100, 1.minute).forKey("hot")
        val attempts = List.tabulate(1000)(n => (if n % 2 == 0 then first else second).attempt(check))
        IO.parSequenceN(64)(attempts).map { results =>
          results.collect { case Decision.Allowed(states, false) => states.head.remaining.get }.sorted shouldBe (0 until 100).toList
          results.count {
            case Decision.Refused(_, _, _, RefusalReason.OverLimit) => true
            case _                                                  => false
          } shouldBe 900
        }
      }
    }

    "match exact integer arithmetic for mixed costs, large products, rollbacks and peeks" in {
      Servers.connect(valkey()).use { conn =>
        val clock  = ManualClock()
        val local  = Store.inMemory[IO](clock)
        val remote = LettuceStore[IO](conn.async(), LettuceConfig.default.withClock(clock))
        val limits = List(
          Limit.tokenBucket("fractional", 13, 7, 37.millis),
          Limit.tokenBucket("large-debt", Int.MaxValue, 2100000000, 83000.days),
          Limit.slidingWindow("tiny", 17, 23.millis),
          Limit.slidingWindow("huge", Int.MaxValue, 49000.days),
          Limit.fixedWindow("fixed", 19, 71.millis),
          Limit.firstHitWindow("first-hit", 19, 71.millis),
        )
        val random = new scala.util.Random(87001L)
        val cases  = limits.flatMap { limit =>
          val period = limit.algorithm.period.toMillis
          val stride = (period / 13).max(1L)
          val less   = limit.algorithm match
            case Algorithm.TokenBucket(max, refill, per) => Limit.tokenBucket(limit.name, max - max / 3, refill, per)
            case Algorithm.SlidingWindow(max, per)       => Limit.slidingWindow(limit.name, max - max / 3, per)
            case Algorithm.FixedWindow(max, per)         => Limit.fixedWindow(limit.name, max - max / 3, per)
            case Algorithm.FirstHitWindow(max, per)      => Limit.firstHitWindow(limit.name, max - max / 3, per)
          List
            .tabulate(100) { i =>
              val time = (i - i % 3 + random.nextInt(5)) * stride
              val used = if i % 5 < 3 then limit else less
              val cost = 1 + random.nextInt(used.algorithm.quota)
              (time, used.forKey("key", cost), i % 4 != 0)
            }
            .scanLeft((0L, limit.forKey("key"), true)) { case ((last, _, consumed), (time, check, consume)) =>
              (if consumed then time else time.max(last), check, consume)
            }
            .tail
        }
        cases.traverse_ { (time, check, consume) =>
          def run(store: Store[IO]) = store.evaluate("arithmetic", Vector(check), consume)
          for
            _        <- IO(clock.set(ManualClock.Epoch.plusMillis(time)))
            expected <- run(local)
            actual   <- run(remote)
          yield withClue(s"${check.limit.name} t=$time cost=${check.cost} consume=$consume")(actual shouldBe expected)
        }.as(succeed)
      }
    }

    "reload after SCRIPT FLUSH without losing or duplicating a charge" in {
      Servers.connect(valkey()).use { conn =>
        val limiter = Limiter(LettuceStore[IO](conn.async(), LettuceConfig.default.withClock(ManualClock())))
        val check   = Limit.fixedWindow("flush", 2, 1.minute).forKey("k")
        for
          first  <- limiter.attempt(check)
          _      <- IO.blocking(conn.sync().scriptFlush())
          second <- limiter.attempt(check)
          third  <- limiter.attempt(check)
        yield
          first.states.head.remaining shouldBe Some(1)
          second.states.head.remaining shouldBe Some(0)
          third shouldBe a[Decision.Refused]
      }
    }

    "start afresh over a value it cannot read and keep the limit" in {
      Servers.connect(valkey()).use { conn =>
        val limiter = Limiter(LettuceStore[IO](conn.async()), LimiterConfig.default[IO].withKeyPrefix("foreign"))
        val limits  = List(
          Limit.fixedWindow("fixed", 2, 1.day),
          Limit.slidingWindow("sliding", 2, 1.day),
          Limit.tokenBucket("tokens", 2, 1, 1.day).onStoreFailure(OnStoreFailure.Refuse),
        )
        val values  = List("3", "", "garbage", "2|f:2:0:86400000|1798761600000|1|0", "1798761600000|1|0|extra")
        (limits.zip(List("f86400000", "s86400000", "t1/86400000")), values).tupled.traverse_ { case ((limit, counter), value) =>
          val check = limit.forKey(value.hashCode.toString)
          val key   = s"foreign:${limit.name}:$counter:${check.key}"
          for
            _         <- IO.blocking(conn.sync().set(key, value))
            seen      <- limiter.peek(check)
            untouched <- IO.blocking(conn.sync().get(key))
            decisions <- limiter.attempt(check).replicateA(3)
            ttl       <- IO.blocking(conn.sync().pttl(key))
          yield withClue(s"${limit.name} over '$value'") {
            untouched shouldBe value
            seen.states.head.remaining shouldBe Some(2)
            decisions.map(_.states.head.remaining) shouldBe List(Some(1), Some(0), Some(0))
            decisions.last should matchPattern { case Decision.Refused(_, _, _, RefusalReason.OverLimit) => }
            ttl.longValue should be > 0L
          }
        }.as(succeed)
      }
    }

    "count another algorithm apart and preserve the longest refusal without partial writes" in {
      Servers.connect(valkey()).use { conn =>
        val limiter = Limiter(LettuceStore[IO](conn.async(), LettuceConfig.default.withClock(ManualClock())))
        val fast    = Limit.fixedWindow("fast", 1, 1.second).forKey("k")
        val slow    = Limit.slidingWindow("slow", 1, 1.minute).forKey("k")
        val idle    = Limit.tokenBucket("idle", 1, 1, 1.day).forKey("k")
        for
          first     <- limiter.attempt(fast, slow)
          failed    <- limiter.attempt(fast, slow, idle)
          untouched <- limiter.attempt(idle)
          changed   <- limiter.attempt(Limit.fixedWindow("slow", 2, 1.second).forKey("k"))
        yield
          first shouldBe a[Decision.Allowed]
          failed shouldBe Decision.Refused(failed.states, failed.states(1), 2.minutes, RefusalReason.OverLimit)
          untouched.states.head.remaining shouldBe Some(0)
          changed.states.head.remaining shouldBe Some(1)
      }
    }
  }

  "A failed store call" should {
    "apply open, closed and mixed policies after the server stops" in {
      IO.blocking(ValkeyContainer.default.start()).flatMap { running =>
        IO.blocking(running.stop()).memoize.flatMap { stop =>
          Servers
            .connect(running.value)
            .use { conn =>
              val store = LettuceStore[IO](conn.async(), LettuceConfig.default.withTimeout(100.millis))
              stop *> failureMatrix(store, _ => true)
            }
            .guarantee(stop)
        }
      }
    }

    "time out a stalled command and honor each failure policy" in {
      Servers.connect(valkey()).use { conn =>
        val store = LettuceStore[IO](conn.async(), LettuceConfig.default.withTimeout(20.millis))
        IO(conn.setAutoFlushCommands(false)) *> failureMatrix(store, _.isInstanceOf[TimeoutException])
      }
    }

    "leave the calls it refused uncharged when a paused server resumes" in {
      Servers.connect(valkey()).use { conn =>
        val limiter = Limiter(LettuceStore[IO](conn.async(), LettuceConfig.default.withTimeout(100.millis)))
        val check   = Limit.tokenBucket("frozen", 10, 1, 1.day).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
        for
          first   <- limiter.attempt(check)
          _       <- IO.blocking(conn.sync().clientPause(1000))
          refused <- limiter.attempt(check).replicateA(3)
          _       <- IO.sleep(1500.millis)
          after   <- limiter.peek(check)
        yield
          first.states.head.remaining shouldBe Some(9)
          refused.foreach {
            case Decision.Refused(_, _, _, RefusalReason.StoreUnavailable) => succeed
            case other                                                     => fail(other.toString)
          }
          after.states.head.remaining shouldBe Some(9)
      }
    }

    "answer at once while a paused server is out, and count again after it is back" in {
      Servers.connect(valkey()).use { conn =>
        val limiter = Limiter(LettuceStore[IO](conn.async(), LettuceConfig.default.withTimeout(200.millis)))
        val check   = Limit.tokenBucket("outage", 100, 1, 1.day).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
        for
          first          <- limiter.attempt(check)
          _              <- IO.blocking(conn.sync().clientPause(2500))
          (took, denied) <- limiter.attempt(check).replicateA(200).timed
          _              <- IO.sleep(4.seconds)
          _              <- limiter.peek(check)
          after          <- limiter.attempt(check)
        yield
          first.states.head.remaining shouldBe Some(99)
          denied.foreach(_ should matchPattern { case Decision.Refused(_, _, _, RefusalReason.StoreUnavailable) => })
          took should be < 2.seconds
          after.states.head.remaining shouldBe Some(98)
      }
    }

    "decide nothing without asking a server that stalled once under concurrent calls" in {
      Servers.connect(valkey()).use { conn =>
        val errors   = AtomicInteger()
        val without  = AtomicInteger()
        val observer = LimiterObserver[IO] {
          case _: LimiterEvent.StoreError       => IO(errors.incrementAndGet(): Unit)
          case _: LimiterEvent.RefusedOnFailure => IO(without.incrementAndGet(): Unit)
          case _                                => IO.unit
        }
        val limiter  = Limiter(LettuceStore[IO](conn.async()), LimiterConfig.default[IO].withObserver(observer))
        val check    = Limit.tokenBucket("stall", 100000, 1, 1.day).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
        for
          _     <- limiter.attempt(check)
          fiber <- (limiter.attempt(check).iterateWhile(_ => without.get < 1) *> limiter.attempt(check).replicateA_(50)).parReplicateA_(20).start
          _     <- IO.sleep(100.millis)
          _     <- IO.blocking(conn.sync().clientPause(300))
          _     <- fiber.joinWithNever.timeout(10.seconds)
        yield
          errors.get should be >= 3
          without.get shouldBe errors.get
      }
    }

    "leave them uncharged after Valkey was busy, and charge as usual afterwards" in busy(valkey())
    "leave them uncharged after Redis 7 was busy, and charge as usual afterwards" in busy(redis())
    "leave them uncharged after Redis 8 was busy, and charge as usual afterwards" in busy(redis8())

    "treat a malformed reply as a failure for open, closed and mixed checks" in {
      Servers.connect(valkey()).use { conn =>
        val real   = new LettuceClientImpl[IO](conn.async(), 250.millis)
        val broken = new ScriptClient[IO]:
          def evalSha(digest: String, keys: Vector[String], args: Vector[String]): IO[Option[Vector[Long]]] =
            real.evalSha("0" * 40, keys, args)
          def eval(script: String, keys: Vector[String], args: Vector[String]): IO[Vector[Long]]            =
            real.eval("return {'wrong', 0, 0}", keys, args)
          def delete(key: String): IO[Unit]                                                                 = real.delete(key)
        val store  = ScriptStore(broken)
        failureMatrix(store, _.isInstanceOf[IllegalArgumentException])
      }
    }
  }

  private def failureMatrix(store: Store[IO], expected: Throwable => Boolean): IO[Assertion] =
    val errors   = AtomicReference(Vector.empty[Throwable])
    val observer = LimiterObserver[IO] {
      case LimiterEvent.StoreError(_, _, error) => IO(errors.updateAndGet(_ :+ error): Unit)
      case _                                    => IO.unit
    }
    val limiter  = Limiter(store, LimiterConfig.default[IO].withObserver(observer).withTimeoutPause(Duration.Zero))
    val open     = Limit.fixedWindow("open", 1, 1.hour).forKey("k")
    val closed   = Limit.fixedWindow("closed", 1, 1.hour).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
    for
      allowed <- limiter.attempt(open)
      refused <- limiter.attempt(closed)
      mixed   <- limiter.attempt(open, closed)
      peek    <- limiter.peek(closed)
      waited  <- limiter.await(10.seconds)(closed)
    yield
      allowed shouldBe Decision.Allowed(allowed.states, true)
      List(refused, mixed, peek, waited).foreach { decision =>
        decision shouldBe Decision.Refused(decision.states, decision.states.find(_.limit == closed.limit).get, 1.second, RefusalReason.StoreUnavailable)
      }
      errors.get.size shouldBe 5
      withClue(errors.get.toString)(errors.get.forall(expected) shouldBe true)
end LettuceSpec
