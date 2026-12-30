package limits4s.testkit

import java.util.UUID

import scala.concurrent.duration.*

import limits4s.*

final class StoreConformance[F[*]](store: Store[F], clock: ManualClock)(using F: Effect[F]):
  private final case class Row(time: Long, cost: Int, remaining: Int, reset: Long, retry: Long = 0, peek: Boolean = false)

  private val scenarios = List(
    Limit.tokenBucket("continuous", 5, 3, 1000.millis)                  -> List(
      Row(0, 5, 0, 1667),
      Row(0, 1, 0, 1667, 334),
      Row(333, 1, 0, 1334, 1),
      Row(334, 1, 0, 1666),
      Row(1000, 2, 2, 1000, peek = true),
      Row(1000, 2, 0, 1667),
      Row(2666, 5, 4, 1, 1),
      Row(2667, 5, 0, 1667),
    ),
    Limit.slidingWindow("weighted", 10, 1000.millis)                    -> List(
      Row(0, 10, 10, 0, peek = true),
      Row(0, 10, 0, 2000),
      Row(0, 1, 0, 2000, 1100),
      Row(1099, 1, 0, 901, 1),
      Row(1100, 1, 0, 1900),
      Row(1500, 4, 4, 1500, peek = true),
      Row(1500, 4, 0, 1500),
      Row(1600, 1, 0, 1400),
      Row(1600, 5, 0, 1400, 567),
      Row(2166, 5, 4, 834, 1),
      Row(2167, 5, 0, 1833),
    ),
    Limit.fixedWindow("fixed", 3, 1.second)                             -> List(
      Row(500, 1, 3, 0, peek = true),
      Row(500, 3, 0, 500),
      Row(510, 1, 0, 490, 490),
      Row(999, 1, 0, 1, 1),
      Row(1000, 3, 0, 1000),
    ),
    Limit.firstHitWindow("first-hit", 3, 1.second)                      -> List(
      Row(500, 1, 3, 0, peek = true),
      Row(500, 1, 2, 1000),
      Row(900, 2, 0, 600),
      Row(1000, 1, 0, 500, 500),
      Row(1499, 1, 0, 1, 1),
      Row(1500, 3, 0, 1000),
    ),
    Limit.tokenBucket("fast", 3, 4, 1.millis)                           -> List(Row(0, 3, 0, 1), Row(0, 1, 0, 1, 1), Row(1, 3, 0, 1)),
    Limit.fixedWindow("backwards", 1, 1.second)                         -> List(Row(777, 1, 0, 223), Row(100, 1, 0, 900, 900), Row(1000, 1, 0, 1000)),
    Limit.tokenBucket("large", Int.MaxValue, Int.MaxValue, 100000.days) -> List(
      Row(0, Int.MaxValue, 0, 8640000000000L),
      Row(1, Int.MaxValue, 0, 8639999999999L, 8639999999999L),
      Row(8640000000000L, Int.MaxValue, 0, 8640000000000L),
    ),
  )

  def run: F[List[String]] = F.suspend {
    val prefix = UUID.randomUUID().toString
    val rows   = scenarios.flatMap { (limit, table) => table.map(row => (limit, row)) }
    F.map(rows.foldLeft(F.pure(List.empty[String])) { case (errors, (limit, row)) =>
      F.flatMap(errors) { failures =>
        F.handleErrorWith(F.suspend {
          clock.set(ManualClock.Epoch.plusMillis(row.time))
          val check = limit.forKey("key", row.cost)
          F.map(store.evaluate(prefix, Vector(check), !row.peek)) { result =>
            val expected = Store.Result(row.remaining, row.reset.millis, row.retry.millis)
            if result == Vector(expected) then failures
            else s"${limit.name} $row expected $expected, got $result" :: failures
          }
        })(error => F.pure(s"${limit.name} $row failed with $error" :: failures))
      }
    })(_.reverse)
  }
