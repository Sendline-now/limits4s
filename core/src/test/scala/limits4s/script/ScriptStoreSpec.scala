package limits4s.script

import java.time.Instant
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
  private val reply = Vector(1700000000000L, 4L, 99L, 0L)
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
        val keys   = Vector(s"p:mail:f3600000:${encoding.encode(check.key)}")
        store.evaluate("p", Vector(check), true).get.head.remaining shouldBe 4
        client.calls.toList shouldBe List((digest, keys, Vector("server", "1", "0", "f", "5", "0", "3600000", "1")))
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
        new Recording(Failure(error))                                  -> 1,
        new Recording(Success(None), Failure(error))                   -> 2,
        new Recording(Success(Some(Vector.empty)))                     -> 1,
        new Recording(Success(None), Success(Vector(1L, -1L, 0L, 0L))) -> 2,
      )
      cases.foreach { (client, count) =>
        val decision = Limiter(ScriptStore(client)).attempt(check).get
        decision shouldBe Decision.Allowed(decision.states, true)
        client.calls.size shouldBe count
      }
    }

    "give each call until its timeout by the server's clock, once one reply has told the time" in {
      val client = new Recording(Success(Some(reply)))
      val store  = ScriptStore(client, ScriptConfig.default.withTimeout(400.millis))
      List.fill(3)(store.evaluate("p", Vector(check), true).get)
      val sent   = client.calls.toList.map(_._3(2).toLong)
      sent.head shouldBe 0L
      sent.tail.foreach(_ should (be >= 1700000000400L and be < 1700000010000L))
    }

    "ask once more, by the time of the late reply, when the server refuses a call as late" in {
      val late    = 1800000000000L
      val replies = scala.collection.mutable.Queue(reply, Vector(late), Vector(late + 1, 3L, 99L, 0L), Vector(late * 2), Vector(late * 3))
      val calls   = ListBuffer.empty[Long]
      val client  = new ScriptClient[Try]:
        def evalSha(digest: String, keys: Vector[String], args: Vector[String]): Try[Option[Vector[Long]]] =
          calls += args(2).toLong
          Success(Some(replies.dequeue()))
        def eval(script: String, keys: Vector[String], args: Vector[String]): Try[Vector[Long]]            = Failure(error)
        def delete(key: String): Try[Unit]                                                                 = Success(())
      val store   = ScriptStore(client)
      List.fill(2)(store.evaluate("p", Vector(check), true).get.head.remaining) shouldBe List(4, 3)
      calls.size shouldBe 3
      calls(1) should be < late
      calls(2) should (be >= late + 250 and be < late + 10000)
      store.evaluate("p", Vector(check), true).failed.get shouldBe an[IllegalArgumentException]
      calls.size shouldBe 5
    }

    "send no deadline with an injected clock" in {
      val client = new Recording(Success(Some(reply)))
      val fifth  = new TimeSource:
        def now: Instant = Instant.ofEpochMilli(5)
      val store  = ScriptStore(client, ScriptConfig.default.withClock(fifth))
      List.fill(2)(store.evaluate("p", Vector(check), true).get)
      client.calls.map(_._3.take(3)).distinct.toList shouldBe List(Vector("5", "1", "0"))
      an[IllegalArgumentException] should be thrownBy ScriptConfig.default.withTimeout(Duration.Zero)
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
