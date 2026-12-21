package limits4s.examples

import scala.concurrent.duration.*

import cats.effect.IO
import metrics4s.Metrics

import limits4s.*
import limits4s.metrics.LimitMetrics

import limits4s.runtime.cats.CatsInstances.given

object Monitoring:
  private val signIn = Limit.slidingWindow("sign-in", 10, 15.minutes).onStoreFailure(OnStoreFailure.Refuse)
  private val writes = Limit.fixedWindow("writes", 30, 1.minute)

  def attach(store: Store[IO])(using Metrics[IO]): IO[Limiter[IO]] =
    LimitMetrics[IO](signIn, writes).map { observer =>
      Limiter(store, LimiterConfig.default[IO].withObserver(observer))
    }
