package limits4s.it

import scala.concurrent.duration.*

import cats.effect.IO
import zio.{Chunk, ZIO}
import zio.schema.Schema
import testkit4s.Service
import org.scalatest.Assertion
import zio.redis.CodecSupplier
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import testkit4s.framework.scalatest.ServiceSuite
import zio.schema.codec.{BinaryCodec, DecodeError}
import testkit4s.testcontainers.{Valkey, ValkeyContainer}

import limits4s.*
import limits4s.testkit.{ManualClock, StoreConformance}
import limits4s.zioredis.{ZioRedisConfig, ZioRedisStore}

import limits4s.runtime.zio.ZioInstances.given

final class ZioRedisSpec extends AsyncWordSpec, AsyncIOSpec, Matchers, ServiceSuite:
  private val valkey = service(ValkeyContainer.default)
  private val redis7 = service(Servers.redis)
  private val redis8 = service(Servers.redis8)

  private val binary = new CodecSupplier:
    def get[A: Schema]: BinaryCodec[A] = new BinaryCodec[A]:
      private val base                                       = CodecSupplier.utf8.get[A]
      def encode(value: A): Chunk[Byte]                      = Chunk.single(0xff.toByte) ++ base.encode(value)
      def decode(value: Chunk[Byte]): Either[DecodeError, A] = base.decode(value.drop(1))
      def streamEncoder: BinaryCodec.BinaryStreamEncoder[A]  = zio.stream.ZPipeline.mapChunks(_.flatMap(encode))
      def streamDecoder: BinaryCodec.BinaryStreamDecoder[A]  = zio.stream.ZPipeline.mapChunksZIO(bytes => ZIO.fromEither(decode(bytes).map(Chunk.single)))

  private def contract(server: Valkey): IO[Assertion] = Servers.zioConnection(server).use { redis =>
    val clock = ManualClock()
    val store = ZioRedisStore(redis, ZioRedisConfig.default.withClock(clock))
    Servers.run(new StoreConformance(store, clock).run).map(_ shouldBe empty)
  }

  private def reloadAndRace(server: Valkey): IO[Assertion] = Servers.zioConnection(server).use { redis =>
    val check   = Limit.fixedWindow("race", 30, 1.minute).forKey("one")
    val limiter = Limiter(ZioRedisStore(redis, ZioRedisConfig.default.withClock(ManualClock()).withTimeout(5.seconds)))
    Servers.run {
      for
        _         <- limiter.reset(check)
        first     <- limiter.attempt(check)
        _         <- redis.scriptFlush()
        second    <- limiter.attempt(check)
        results   <- ZIO.foreachPar(1 to 200)(_ => limiter.attempt(check)).withParallelism(16)
        _         <- limiter.reset(check)
        remaining <- redis.exists("limits4s:race:f60000:one")
      yield
        first.states.head.remaining shouldBe Some(29)
        second.states.head.remaining shouldBe Some(28)
        results.count(_.isInstanceOf[Decision.Allowed]) shouldBe 28
        results.flatMap(_.states.head.remaining).count(_ == 0) shouldBe 173
        remaining shouldBe 0L
    }
  }

  private def stalled(service: Service[Valkey]): IO[Assertion] =
    IO.blocking(service.start())
      .bracket { owned =>
        val server = owned.value
        Servers.zioConnection(server).use { redis =>
          val check   = Limit.fixedWindow("stalled", 1, 1.hour)
          val open    = check.forKey("k")
          val closed  = check.onStoreFailure(OnStoreFailure.Refuse).forKey("other")
          val limiter = Limiter(ZioRedisStore(redis, ZioRedisConfig.default.withTimeout(100.millis)))
          val before  = check.forKey("before")
          Servers.connect(server).use { conn =>
            Servers.run(limiter.attempt(before)) *> IO.blocking(conn.sync().clientPause(1500L)) *> Servers.run {
              for
                one  <- limiter.attempt(open)
                two  <- limiter.attempt(closed)
                both <- limiter.attempt(open, closed)
                _    <- ZIO.sleep(zio.Duration.fromMillis(2000))
                late <- limiter.peek(open, closed)
              yield
                one shouldBe Decision.Allowed(one.states, true)
                two shouldBe Decision.Refused(two.states, two.states.find(_.limit == closed.limit).get, 1.second, RefusalReason.StoreUnavailable)
                both shouldBe Decision.Refused(both.states, both.states.find(_.limit == closed.limit).get, 1.second, RefusalReason.StoreUnavailable)
                late.states.map(_.remaining) shouldBe Vector(Some(1), Some(1))
            }
          }
        }

      }(owned => IO.blocking(owned.stop()))

  "The ZIO client" should {
    "run every store step on Valkey" in contract(valkey())
    "run every store step on Redis 7" in contract(redis7())
    "run every store step on Redis 8" in contract(redis8())
    "reload and admit exactly the quota on Valkey" in reloadAndRace(valkey())
    "reload and admit exactly the quota on Redis 7" in reloadAndRace(redis7())
    "reload and admit exactly the quota on Redis 8" in reloadAndRace(redis8())

    "reset the raw UTF-8 key even when ordinary commands use a binary prefix" in {
      Servers.zioConnection(valkey(), binary).use { redis =>
        val check   = Limit.fixedWindow("binary", 1, 1.hour).forKey("ключ")
        val limiter = Limiter(ZioRedisStore(redis, ZioRedisConfig.default.withClock(ManualClock())))
        Servers.run {
          for
            first   <- limiter.attempt(check)
            count   <- redis.del("limits4s:binary:f3600000:ключ")
            blocked <- limiter.attempt(check)
            _       <- limiter.reset(check)
            last    <- limiter.attempt(check)
          yield
            first.states.head.remaining shouldBe Some(0)
            count shouldBe 0L
            blocked shouldBe a[Decision.Refused]
            last shouldBe first
        }
      }
    }

    "apply the three failure policies on a paused Valkey server" in stalled(ValkeyContainer.default)
    "apply the three failure policies on a paused Redis server" in stalled(Servers.redis)
  }
