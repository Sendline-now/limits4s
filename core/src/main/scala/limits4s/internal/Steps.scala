package limits4s.internal

import java.time.Instant

import scala.concurrent.duration.*

import limits4s.*

private[limits4s] object Steps:
  private val MaxTime  = 1L << 51
  private val MaxDelay = Long.MaxValue / 1000000L

  def millis(instant: Instant): Long =
    if instant.getEpochSecond < 0 then 0L
    else if instant.getEpochSecond >= MaxTime / 1000 then MaxTime
    else instant.toEpochMilli

  enum State:
    case Bucket(debt: BigInt)
    case Window(current: Int, previous: Int)

  final case class Entry(algorithm: Algorithm, updated: Long, state: State)
  final case class Step(next: Entry, before: Store.Result, after: Store.Result)

  def apply(saved: Option[Entry], now: Long, check: Check): Step =
    val algorithm = check.limit.algorithm
    val entry     = saved.filter(_.algorithm == algorithm)
    val time      = entry.fold(now)(_.updated.max(now))
    val offset    = time - now
    val per       = algorithm.period.toMillis
    val cost      = check.cost

    def delay(value: Long): FiniteDuration =
      if value == 0 then Duration.Zero else (offset + value).min(MaxDelay).millis

    def step(next: State, remaining: Int, reset: Long, retry: Long, full: Long): Step =
      val before = Store.Result(remaining, delay(reset), delay(retry))
      val after  = if retry == 0 then Store.Result(remaining - cost, delay(full), Duration.Zero) else before
      Step(Entry(algorithm, time, next), before, after)

    algorithm match
      case Algorithm.TokenBucket(capacity, refill, _) =>
        val debt      = entry match
          case Some(Entry(_, last, State.Bucket(units))) => (units - BigInt(time - last) * refill).max(BigInt(0))
          case _                                         => BigInt(0)
        val remaining = capacity - ceil(debt, per).toInt
        val next      = debt + BigInt(cost) * per
        val retry     = if remaining >= cost then 0L else ceil(next - BigInt(capacity) * per, refill)
        step(State.Bucket(next), remaining, ceil(debt, refill), retry, if retry == 0 then ceil(next, refill) else 0L)
      case window                                     =>
        val sliding             = window match
          case Algorithm.SlidingWindow(_, _) => true
          case _                             => false
        val index               = time / per
        val left                = per - time % per
        val (current, previous) = entry match
          case Some(Entry(_, last, State.Window(count, older))) if last / per == index            => (count, older)
          case Some(Entry(_, last, State.Window(count, _))) if sliding && last / per == index - 1 => (0, count)
          case _                                                                                  => (0, 0)
        val remaining           = window.quota - current - ceil(BigInt(previous) * left, per).toInt
        val full                = if sliding then left + per else left
        val reset               = if current > 0 then full else if previous > 0 then left else 0L
        val room                = window.quota - cost
        val retry               =
          if remaining >= cost then 0L
          else if !sliding then left
          else if current <= room then left - (BigInt(room - current) * per / previous).toLong
          else full - (BigInt(room) * per / current).toLong
        val count               = if retry == 0 then current + cost else current
        step(State.Window(count, previous), remaining, reset, retry, full)
    end match
  end apply

  private def ceil(n: BigInt, d: Long): Long = ((n + d - 1) / d).toLong
