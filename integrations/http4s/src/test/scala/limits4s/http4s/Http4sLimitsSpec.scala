package limits4s.http4s

import scala.concurrent.duration.*

import cats.syntax.all.*
import cats.effect.{IO, Ref}
import org.http4s.HttpRoutes
import org.http4s.client.Client
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.{HttpApp, Method, Request, Response, Status, Uri}

import bridge4s.DelegatingEffect

import limits4s.*
import limits4s.testkit.{ManualClock, FaultyStore}

import limits4s.runtime.cats.CatsInstances.given

final class Http4sLimitsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private val check   = Limit.fixedWindow("events", 1, 1500.millis).forKey("account")
  private val request = Request[IO](Method.GET, Uri.unsafeFromString("/events"))

  private def headers(response: Response[IO]): Map[String, String] =
    response.headers.headers.map(h => h.name.toString.toLowerCase(java.util.Locale.ROOT) -> h.value).toMap

  private def app(limiter: Limiter[IO], calls: Ref[IO, Int], style: HeaderStyle, custom: Boolean = false, charged: Check = check): HttpApp[IO] =
    val routes = HttpRoutes.of[IO] { case _ => calls.update(_ + 1).as(Response[IO]().withEntity("ok")) }
    val wrap   =
      if custom
      then Http4sLimits.server(limiter, style, _ => Response[IO](Status.Forbidden).putHeaders("X-Reason" -> "quota").withEntity("slow down"))(_ => List(check))
      else Http4sLimits.server(limiter, style)(req => if req.uri.path == request.uri.path then List(charged) else Nil)
    wrap(routes).orNotFound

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
  }

  "The client" should {
    "wait before sending to the same host and keep other hosts independent" in {
      val clock                                 = ManualClock(java.time.Instant.EPOCH)
      val normal                                = summon[Effect[IO]]
      val controlled                            = new DelegatingEffect[IO](normal):
        override def monotonic: IO[FiniteDuration]             = IO(clock.now.toEpochMilli.millis)
        override def sleep(duration: FiniteDuration): IO[Unit] = IO(clock.advance(duration))
      val limiter                               = Limiter.inMemory[IO](clock)(using controlled)
      val outbound                              = Limit.fixedWindow("out", 1, 1.second)
      def send(client: Client[IO], url: String) = client.status(Request[IO](uri = Uri.unsafeFromString(url)))

      for
        times  <- Ref.of[IO, List[Long]](Nil)
        base    = Client.fromHttpApp(HttpApp[IO](_ => times.update(_ :+ clock.now.toEpochMilli).as(Response[IO]())))
        client  = Http4sLimits.client(limiter, outbound, 1.second)(base)
        _      <- send(client, "https://one.test/a")
        _      <- send(client, "https://two.test/a")
        status <- send(client, "https://one.test/b")
        sent   <- times.get
      yield
        status shouldBe Status.Ok
        sent shouldBe List(0L, 0L, 1000L)
    }

    "count every spelling of a host as one and leave a request without a host alone" in {
      val limiter = Limiter.inMemory[IO](ManualClock())
      val base    = Client.fromHttpApp(HttpApp[IO](_ => IO.pure(Response[IO]())))
      val client  = Http4sLimits.client(limiter, Limit.fixedWindow("out", 1, 1.hour), Duration.Zero)(base)
      val urls    = List("https://example.org/a", "https://EXAMPLE.org/b", "https://example.org./c", "https://example.org:8443/d", "https://example.com/a", "/a", "/b")
      urls.traverse(url => client.status(Request[IO](uri = Uri.unsafeFromString(url)))).map { statuses =>
        statuses.map(_.code) shouldBe List(200, 429, 429, 429, 200, 200, 200)
      }
    }

    "take the caller's own key, or none to let a request through" in {
      val limiter = Limiter.inMemory[IO](ManualClock())
      val base    = Client.fromHttpApp(HttpApp[IO](_ => IO.pure(Response[IO]())))
      val wrap    = Http4sLimits.client(limiter, Limit.fixedWindow("out", 1, 1.hour), Duration.Zero, (req: Request[IO]) => req.uri.query.params.get("tenant"))
      val urls    = List("https://a.test/?tenant=one", "https://b.test/?tenant=one", "https://a.test/?tenant=two", "https://a.test/", "https://a.test/")
      urls.traverse(url => wrap(base).status(Request[IO](uri = Uri.unsafeFromString(url)))).map(_.map(_.code) shouldBe List(200, 429, 200, 200, 200))
    }

    "mark its own refusal so that a caller can tell it from a 429 the upstream sent" in {
      val limiter  = Limiter.inMemory[IO](ManualClock())
      val upstream = Client.fromHttpApp(HttpApp[IO](_ => IO.pure(Response[IO](Status.TooManyRequests))))
      val client   = Http4sLimits.clientFor(limiter, Duration.Zero)(_ => List(check))(upstream)
      for
        remote <- client.run(request).use(res => IO.pure((res.status, Http4sLimits.refusedLocally(res))))
        local  <- client.run(request).use(res => IO.pure((res.status, Http4sLimits.refusedLocally(res), headers(res).get("limits4s-refusal"))))
      yield
        remote shouldBe (Status.TooManyRequests, false)
        local shouldBe (Status.TooManyRequests, true, Some("local"))
    }

    "refuse locally when the combined wait would exceed the budget and debit neither check" in {
      val limiter = Limiter.inMemory[IO](ManualClock())
      val extra   = check.limit.forKey("other")
      val base    = Client.fromHttpApp(HttpApp[IO](_ => IO.raiseError(new AssertionError("request was sent"))))
      val client  = Http4sLimits.clientFor(limiter, 1.second)(_ => List(check, extra))(base)
      for
        _      <- limiter.attempt(check)
        result <- client.run(request).use { res => IO.pure((res.status, headers(res)("retry-after"))) }
        after  <- limiter.attempt(extra)
      yield
        result shouldBe (Status.TooManyRequests, "2")
        after shouldBe a[Decision.Allowed]
    }
  }
