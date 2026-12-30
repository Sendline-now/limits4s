package limits4s.sttpclient

import scala.concurrent.duration.*

import cats.syntax.all.*
import cats.effect.{IO, Ref}
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import sttp.client4.testing.BackendStub
import cats.effect.testing.scalatest.AsyncIOSpec
import sttp.client4.impl.cats.CatsMonadError
import sttp.client4.{asStringAlways, basicRequest, Backend, GenericRequest}
import sttp.model.{StatusCode, Uri}

import limits4s.*
import limits4s.testkit.{FaultyStore, ManualClock}

import limits4s.runtime.cats.CatsInstances.given

final class SttpLimitsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private val limit = Limit.fixedWindow("out", 1, 1.hour)

  private def upstream(sent: Ref[IO, List[String]], status: StatusCode = StatusCode.Ok): Backend[IO] =
    BackendStub(new CatsMonadError[IO]).whenAnyRequest.thenRespondF { request =>
      sent.update(_ :+ request.uri.toString).as(sttp.client4.testing.ResponseStub.adjust("pong", status))
    }

  private def get(backend: Backend[IO], url: String): IO[Either[Throwable, Int]] =
    basicRequest.get(Uri.unsafeParse(url)).response(asStringAlways).send(backend).map(_.code.code).attempt

  "A limited backend" should {
    "send one request per host, count every spelling of a host as one and never send a refused request" in {
      for
        sent   <- Ref.of[IO, List[String]](Nil)
        backend = SttpLimits.wrap(upstream(sent), Limiter.inMemory[IO](ManualClock()), Duration.Zero)(SttpLimits.perHost(limit))
        codes  <- List("https://example.org/a", "https://EXAMPLE.org/b", "https://example.org./c", "https://example.com/d").traverse(get(backend, _))
        urls   <- sent.get
      yield
        codes.map(_.toOption) shouldBe List(Some(200), None, None, Some(200))
        urls shouldBe List("https://example.org/a", "https://example.com/d")
        codes(1).left.toOption.get match
          case error: LimitRefusedException =>
            error.refused.reason shouldBe RefusalReason.OverLimit
            error.refused.blocker.key shouldBe "example.org"
            error.getMessage should include("limit out refused the request")
            error.getMessage should not include "example.org"
          case other                        => fail(other)
    }

    "choose the checks when the request runs, let one without checks through and return an upstream 429 unchanged" in {
      for
        sent    <- Ref.of[IO, List[String]](Nil)
        store    = new FaultyStore(Store.inMemory[IO](ManualClock()))
        checks   = (request: GenericRequest[?, ?]) => request.uri.params.get("tenant").map(limit.onStoreFailure(OnStoreFailure.Refuse).forKey(_)).toList
        backend  = SttpLimits.wrap(upstream(sent, StatusCode.TooManyRequests), Limiter(store), Duration.Zero)(checks)
        request  = get(backend, "https://a.test/?tenant=one")
        first   <- request
        second  <- request
        free    <- get(backend, "https://a.test/")
        _       <- IO(store.fail(new IllegalStateException("offline")))
        offline <- get(backend, "https://a.test/?tenant=two")
        count   <- sent.get
      yield
        first shouldBe Right(429)
        second.left.toOption.get shouldBe a[LimitRefusedException]
        free shouldBe Right(429)
        offline.left.toOption.get.getMessage should include("StoreUnavailable")
        count.size shouldBe 2
    }

    "wait for capacity within the budget before it sends" in {
      val fast = Limit.tokenBucket("fast", 1, 1, 200.millis)
      for
        sent   <- Ref.of[IO, List[String]](Nil)
        backend = SttpLimits.wrap(upstream(sent), Limiter.inMemory[IO], 5.seconds)(SttpLimits.perHost(fast))
        timed  <- (get(backend, "https://a.test/1") *> get(backend, "https://a.test/2")).timed
        count  <- sent.get
      yield
        timed._2 shouldBe Right(200)
        timed._1 should be >= 190.millis
        count.size shouldBe 2
    }
  }
