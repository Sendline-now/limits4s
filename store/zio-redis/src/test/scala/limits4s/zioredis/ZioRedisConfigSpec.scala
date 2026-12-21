package limits4s.zioredis

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.{Clock, KeyEncoding}

final class ZioRedisConfigSpec extends AnyWordSpec, Matchers:
  "ZioRedisConfig" should {
    "preserve script settings across timeout changes and leave the default unchanged" in {
      val original = ZioRedisConfig.default
      val tuned    = original.withKeyEncoding(KeyEncoding.Sha256).withClock(Clock.system).withTimeout(1.second)

      original.timeout shouldBe 250.millis
      original.script.clock shouldBe None
      original.script.keyEncoding shouldBe KeyEncoding.Plain
      tuned.script.clock shouldBe Some(Clock.system)
      tuned.script.keyEncoding shouldBe KeyEncoding.Sha256
      tuned.timeout shouldBe 1.second
      an[IllegalArgumentException] should be thrownBy original.withTimeout(Duration.Zero)
      an[IllegalArgumentException] should be thrownBy original.withTimeout((-1).millis)
    }
  }
