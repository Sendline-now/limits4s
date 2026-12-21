package limits4s.script

import java.util.HexFormat
import java.security.MessageDigest
import java.nio.charset.StandardCharsets

import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}
import scala.collection.mutable.ListBuffer

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.*

import limits4s.Immediate.given

final class ScriptStoreSpec extends AnyWordSpec, Matchers:
  private val check = Limit.fixedWindow("mail", 5, 1.hour).forKey("имя@example.org")
  private val reply = Vector(4L, 99L, 0L)
  private val error = IllegalStateException("unavailable")

  private final class Recording(hit: Try[Option[Vector[Long]]], loaded: Try[Vector[Long]] = Success(reply)) extends ScriptClient[Try]:
    val calls                                                                                          = ListBuffer.empty[(String, Vector[String], Vector[String])]
    def evalSha(digest: String, keys: Vector[String], args: Vector[String]): Try[Option[Vector[Long]]] =
      calls += ((digest, keys, args))
      hit
    def eval(script: String, keys: Vector[String], args: Vector[String]): Try[Vector[Long]]            =
      calls += ((script, keys, args))
      loaded
    def delete(key: String): Try[Unit]                                                                 =
      calls += (("delete", Vector(key), Vector.empty))
      Success(())

  "A script store" should {
    "send only the digest on a hit and delete precisely the same plain or encoded key" in {
      KeyEncoding.values.foreach { encoding =>
        val client = new Recording(Success(Some(reply)))
        val store  = ScriptStore(client, ScriptConfig.default.withKeyEncoding(encoding))
        val digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(ScriptStore.script.getBytes(StandardCharsets.UTF_8)))
        val keys   = Vector(s"p:mail:${encoding.encode(check.key)}")
        store.evaluate("p", Vector(check), true).get.head.remaining shouldBe 4
        client.calls.toList shouldBe List((digest, keys, Vector("server", "1", "f", "5", "0", "3600000", "1")))
        store.reset("p", check).get
        client.calls.size shouldBe 2
        client.calls.last shouldBe (("delete", keys, Vector.empty))
      }
    }

    "send the script once on a miss with identical keys and arguments" in {
      val client = new Recording(Success(None))
      ScriptStore(client).evaluate("p", Vector(check), true).get.head.remaining shouldBe 4
      client.calls.size shouldBe 2
      client.calls.last shouldBe client.calls.head.copy(_1 = ScriptStore.script)
      client.calls.head._1 shouldBe ScriptStore.digest
    }

    "never replay a failed command or treat an invalid reply as a cache miss" in {
      val cases = List(
        new Recording(Failure(error))                              -> 1,
        new Recording(Success(None), Failure(error))               -> 2,
        new Recording(Success(Some(Vector.empty)))                 -> 1,
        new Recording(Success(None), Success(Vector(-1L, 0L, 0L))) -> 2,
      )
      cases.foreach { (client, count) =>
        val decision = Limiter(ScriptStore(client)).attempt(check).get
        decision shouldBe Decision.Allowed(decision.states, true)
        client.calls.size shouldBe count
      }
    }

    "identify operations, keep keys out of events and validate configuration immediately" in {
      val events  = ListBuffer.empty[LimiterEvent]
      val config  = LimiterConfig.default[Try].withObserver(LimiterObserver(event => Try(events.addOne(event): Unit)))
      val limiter = Limiter.inMemory(config)
      limiter.peek(check).get: Unit
      limiter.attempt(check).get: Unit
      limiter.reset(check).get
      events.map(_.operation).toList shouldBe List(Operation.Peek, Operation.Peek, Operation.Attempt, Operation.Attempt, Operation.Reset)
      events.mkString should not include check.key
      an[IllegalArgumentException] should be thrownBy config.withFailureRetryAfter((-1).millis)
      an[IllegalArgumentException] should be thrownBy config.withKeyPrefix("")
      config.withFailureRetryAfter(Duration.Zero).failureRetryAfter shouldBe Duration.Zero
    }

    "compare checks and limits by value and redact caller keys in diagnostics" in {
      val same = Limit.fixedWindow("mail", 5, 60.minutes).forKey(check.key)
      same shouldBe check
      Set(check, same).size shouldBe 1
      same.limit.onStoreFailure(OnStoreFailure.Refuse) should not be check.limit
      same.toString should include("mail")
      same.toString should not include check.key
    }
  }
