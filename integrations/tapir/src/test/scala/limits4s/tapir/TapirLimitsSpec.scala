package limits4s.tapir

import scala.concurrent.duration.*

import sttp.tapir.*
import cats.effect.{IO, Ref}
import sttp.model.StatusCode
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import sttp.tapir.server.model.ValuedEndpointOutput
import org.http4s.{HttpApp, Method, Request, Response, Status, Uri}
import sttp.tapir.server.http4s.{Http4sServerInterpreter, Http4sServerOptions}

import limits4s.*
import limits4s.testkit.{ManualClock, FaultyStore}

import limits4s.runtime.cats.CatsInstances.given

final class TapirLimitsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private val check   = Limit.fixedWindow("events", 1, 1500.millis).forKey("account")
  private val request = Request[IO](Method.GET, Uri.unsafeFromString("/events"))

  private def headers(response: Response[IO]): Map[String, String] =
    response.headers.headers.map(h => h.name.toString.toLowerCase(java.util.Locale.ROOT) -> h.value).toMap

  private def app(limiter: Limiter[IO], calls: Ref[IO, Int], style: HeaderStyle, custom: Boolean = false, charged: Check = check): HttpApp[IO] =
    val events      = endpoint.get.in("events").name("events").out(stringBody)
    val free        = endpoint.get.in("free").out(stringBody)
    def respond     = calls.update(_ + 1).as("ok")
    val endpoints   = List(events.serverLogicSuccess[IO](_ => respond), free.serverLogicSuccess[IO](_ => respond))
    val interceptor =
      if custom
      then
        TapirLimits(limiter, style, _ => ValuedEndpointOutput(statusCode(StatusCode.Forbidden).and(header[String]("X-Reason")).and(stringBody), ("quota", "slow down")))(
          (_, _) => List(check)
        )
      else
        TapirLimits(limiter, style) { (req, matched) =>
          if matched.info.name.contains("events") && req.pathSegments == List("events") then List(charged) else Nil
        }
    val options     = Http4sServerOptions.customiseInterceptors[IO].options.appendInterceptor(interceptor)
    Http4sServerInterpreter[IO](options).toRoutes(endpoints).orNotFound

  "The server" should {
    HeaderStyle.values.foreach { style =>
      s"charge once, report $style balances, and refuse the next request before running the handler" in {
        for
          calls    <- Ref.of[IO, Int](0)
          run       = app(Limiter.inMemory[IO](ManualClock()), calls, style)
          ok       <- run(request)
          denied   <- run(request)
          body     <- denied.as[String]
          count    <- calls.get
          free     <- run(request.withUri(Uri.unsafeFromString("/free")))
          freeBody <- free.as[String]
        yield
          count shouldBe 1
          ok.status shouldBe Status.Ok
          denied.status shouldBe Status.TooManyRequests
          body shouldBe "Too many requests"
          headers(denied)("retry-after") shouldBe "2"
          headers(ok) should not contain key("retry-after")
          val expected = style match
            case HeaderStyle.Legacy     => Map("ratelimit-limit" -> "1", "ratelimit-remaining" -> "0", "ratelimit-reset" -> "2")
            case HeaderStyle.Structured => Map("ratelimit" -> "\"events\";a=0;w=2", "ratelimit-policy" -> "\"events\";q=1;w=2")
          List(ok, denied).foreach { res => headers(res).filter(_._1.startsWith("ratelimit")) shouldBe expected }
          freeBody shouldBe "ok"
          free.status shouldBe Status.Ok
          headers(free).keys.exists(k => k.startsWith("ratelimit") || k == "retry-after") shouldBe false
      }

      s"omit $style headers when the store fails open" in {
        val store = new FaultyStore(Store.inMemory[IO]())
        store.fail(new IllegalStateException("offline"))
        for
          calls    <- Ref.of[IO, Int](0)
          response <- app(Limiter(store), calls, style)(request)
        yield
          response.status shouldBe Status.Ok
          headers(response).keys.exists(k => k.startsWith("ratelimit") || k == "retry-after") shouldBe false
      }
    }

    "answer 503 with the retry hint when a closed limit meets an unavailable store" in {
      val store  = new FaultyStore(Store.inMemory[IO]())
      val closed = check.limit.onStoreFailure(OnStoreFailure.Refuse).forKey("account")
      store.fail(new IllegalStateException("offline"))
      for
        calls    <- Ref.of[IO, Int](0)
        response <- app(Limiter(store), calls, HeaderStyle.Legacy, charged = closed)(request)
        body     <- response.as[String]
        count    <- calls.get
      yield
        count shouldBe 0
        response.status shouldBe Status.ServiceUnavailable
        body shouldBe "Service unavailable"
        headers(response)("retry-after") shouldBe "1"
        headers(response).keys.exists(_.startsWith("ratelimit")) shouldBe false
    }

    "keep the application's refusal status, body and extra headers" in {
      for
        calls <- Ref.of[IO, Int](0)
        run    = app(Limiter.inMemory[IO](ManualClock()), calls, HeaderStyle.Legacy, custom = true)
        _     <- run(request)
        res   <- run(request)
        body  <- res.as[String]
      yield
        res.status shouldBe Status.Forbidden
        body shouldBe "slow down"
        headers(res)("x-reason") shouldBe "quota"
        headers(res)("retry-after") shouldBe "2"
    }

    "encode optional endpoint outputs from the decision in server logic" in {
      val limiter   = Limiter.inMemory[IO](ManualClock())
      val described = endpoint.get.in("events").out(TapirLimits.headers()).out(stringBody)
      val logic     = described.serverLogicSuccess[IO](_ => limiter.attempt(check).map(d => (RateLimitHeaders.of(d), "ok")))
      val run       = Http4sServerInterpreter[IO]().toRoutes(logic).orNotFound
      run(request).map { res =>
        headers(res) should not contain key("retry-after")
        headers(res)("ratelimit-remaining") shouldBe "0"
      }
    }
  }
