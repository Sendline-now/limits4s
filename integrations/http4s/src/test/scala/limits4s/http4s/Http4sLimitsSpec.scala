package limits4s.http4s

import scala.concurrent.duration.*

import cats.effect.{IO, Ref}
import org.http4s.HttpRoutes
import org.http4s.client.Client
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.{HttpApp, Method, Request, Response, Status, Uri}

import limits4s.*
import limits4s.testkit.{ManualClock, FaultyStore}

import limits4s.runtime.cats.CatsInstances.given

final class Http4sLimitsSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  private val check   = Limit.fixedWindow("events", 1, 1500.millis).forKey("account")
  private val request = Request[IO](Method.GET, Uri.unsafeFromString("/events"))

  private def headers(response: Response[IO]): Map[String, String] =
    response.headers.headers.map(h => h.name.toString.toLowerCase(java.util.Locale.ROOT) -> h.value).toMap

  private def app(limiter: Limiter[IO], calls: Ref[IO, Int], style: HeaderStyle, custom: Boolean = false): HttpApp[IO] =
    val routes = HttpRoutes.of[IO] { case _ => calls.update(_ + 1).as(Response[IO]().withEntity("ok")) }
    val wrap   =
      if custom
      then Http4sLimits.server(limiter, style, _ => Response[IO](Status.Forbidden).putHeaders("X-Reason" -> "quota").withEntity("slow down"))(_ => List(check))
      else Http4sLimits.server(limiter, style)(req => if req.uri.path == request.uri.path then List(check) else Nil)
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
      val controlled                            = new Effect[IO]:
        export normal.{sleep as _, monotonic as _, *}
        override def monotonic: IO[FiniteDuration]    = IO(clock.now.toEpochMilli.millis)
        def sleep(duration: FiniteDuration): IO[Unit] = IO(clock.advance(duration))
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
