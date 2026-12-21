package limits4s.script

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.*
import limits4s.script.internal.ScriptReply

final class ScriptReplySpec extends AnyWordSpec, Matchers:
  private val limit = Limit.fixedWindow("requests", 5, 1.second)
  private val check = limit.forKey("first", 3)

  "The script reply decoder" should {
    "reject malformed, negative, impossible and overflowing counters" in {
      val invalid = List(
        List.empty[Long],
        List(0L, 1L),
        List(-1L, 1L, 1L),
        List(Long.MaxValue, 1L, 0L),
        List(1L, 1L, 2L),
        List(3L, 1L, 0L),
        List(0L, 0L, 0L),
        List(3L, 1L, 1L),
        List(1L, Long.MaxValue, 0L),
      )
      invalid.foreach { reply =>
        an[IllegalArgumentException] should be thrownBy ScriptReply.decode(Vector(check), reply.toVector, consume = true)
      }
      ScriptReply.decode(Vector(check), Vector(5L, 0L, 0L), consume = false) shouldBe Vector(Store.Result(5, Duration.Zero, Duration.Zero))
    }

    "accept an untouched full balance alongside a refusal" in {
      ScriptReply.decode(Vector(check, limit.forKey("second")), List(2L, 20L, 20L, 5L, 0L, 0L).toVector, consume = true) shouldBe Vector(
        Store.Result(2, 20.millis, 20.millis),
        Store.Result(5, Duration.Zero, Duration.Zero),
      )
    }
  }
