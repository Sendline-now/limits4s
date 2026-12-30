package user

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

final class PublicApiSpec extends AnyWordSpec, Matchers:
  "The names of the core" should {
    "stay clear of cats-effect under wildcard imports" in {
      assertCompiles("""
        import cats.effect.*
        import limits4s.*
        type Names = (Limit, Check, Algorithm, OnStoreFailure, Decision, LimitState, RefusalReason, HeaderStyle, KeyEncoding, TimeSource, Operation, LimiterEvent)
        type Kinds = (Limiter[IO], LimiterConfig[IO], LimiterObserver[IO], Store[IO], Effect[IO], Clock[IO])
        val system = TimeSource.system
        val fields = RateLimitHeaders
      """)
    }

    "stay clear of ZIO under wildcard imports" in {
      assertCompiles("""
        import zio.*
        import limits4s.*
        type Names = (Limit, Check, Algorithm, OnStoreFailure, Decision, LimitState, RefusalReason, HeaderStyle, KeyEncoding, TimeSource, Operation, LimiterEvent)
        type Kinds = (Limiter[Task], LimiterConfig[Task], LimiterObserver[Task], Store[Task], Effect[Task], Clock)
        val system = TimeSource.system
        val fields = RateLimitHeaders
      """)
    }

    "stay clear of rapid under wildcard imports" in {
      assertCompiles("""
        import rapid.*
        import limits4s.*
        type Names = (Limit, Check, Algorithm, OnStoreFailure, Decision, LimitState, RefusalReason, HeaderStyle, KeyEncoding, TimeSource, Operation, LimiterEvent)
        type Kinds = (Limiter[Task], LimiterConfig[Task], LimiterObserver[Task], Store[Task], Effect[Task])
        val system = TimeSource.system
        val fields = RateLimitHeaders
      """)
    }

    "need an explicit import of Check next to a wildcard import of Kyo" in {
      assertCompiles("""
        import kyo.*
        import limits4s.*
        import limits4s.Check
        import limits4s.runtime.kyo.KIO
        type Names = (Limit, Check, Algorithm, OnStoreFailure, Decision, LimitState, RefusalReason, HeaderStyle, KeyEncoding, TimeSource, Operation, LimiterEvent)
        type Kinds = (Limiter[KIO], LimiterConfig[KIO], LimiterObserver[KIO], Store[KIO], Effect[KIO], Clock)
        val system = TimeSource.system
        val fields = RateLimitHeaders
      """)
    }
  }

  "The state of a limit" should {
    "be readable and not constructible outside the library" in {
      assertCompiles("def spent(state: limits4s.LimitState): Boolean = state.remaining.exists(_ < state.cost)")
      assertDoesNotCompile("def state(limit: limits4s.Limit) = limits4s.LimitState(limit, \"key\", 1, None, None)")
      assertDoesNotCompile("def free(state: limits4s.LimitState) = state.copy(cost = 0)")
    }
  }

  "The http4s middleware" should {
    "ask for no more than Sync" in {
      assertCompiles("""
        import org.http4s.HttpRoutes
        import cats.effect.kernel.Sync
        import org.http4s.client.Client
        import scala.concurrent.duration.*
        import limits4s.*
        import limits4s.http4s.Http4sLimits
        def server[F[*]: Sync](limiter: Limiter[F]): HttpRoutes[F] => HttpRoutes[F] = Http4sLimits.server(limiter)(_ => Nil)
        def client[F[*]: Sync](limiter: Limiter[F], limit: Limit): Client[F] => Client[F] = Http4sLimits.client(limiter, limit, 1.second)
      """)
    }
  }
