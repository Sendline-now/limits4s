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

  final case class Entry(updated: Long, state: State)
  final case class Step(next: Entry, before: Store.Result, after: Store.Result)

  def apply(entry: Option[Entry], now: Long, check: Check): Step =
    val algorithm = check.limit.algorithm
    val time      = entry.fold(now)(_.updated.max(now))
    val offset    = time - now
    val per       = algorithm.period.toMillis
    val cost      = check.cost

    def delay(value: Long): FiniteDuration =
      if value == 0 then Duration.Zero else (offset + value).min(MaxDelay).millis

    def step(next: State, remaining: Int, reset: Long, retry: Long, full: Long, updated: Long = time): Step =
      val before = Store.Result(remaining, delay(reset), delay(retry))
      val after  = if retry == 0 then Store.Result(remaining - cost, delay(full), Duration.Zero) else before
      Step(Entry(updated, next), before, after)

    algorithm match
      case Algorithm.TokenBucket(capacity, refill, _) =>
        val debt      = entry match
          case Some(Entry(last, State.Bucket(units))) => (units - BigInt(time - last) * refill).max(BigInt(0))
          case _                                      => BigInt(0)
        val remaining = (capacity - ceil(debt, per)).max(0L).toInt
        val next      = debt + BigInt(cost) * per
        val retry     = if remaining >= cost then 0L else ceil(next - BigInt(capacity) * per, refill)
        step(State.Bucket(next), remaining, ceil(debt, refill), retry, if retry == 0 then ceil(next, refill) else 0L)
      case Algorithm.FirstHitWindow(max, _)           =>
        val (opened, count) = entry match
          case Some(Entry(start, State.Window(spent, _))) if time - start < per => (start, spent)
          case _                                                                => (time, 0)
        val left            = opened + per - time
        val remaining       = (max - count).max(0)
        val retry           = if remaining >= cost then 0L else left
        step(State.Window(if retry == 0 then count + cost else count, 0), remaining, if count > 0 then left else 0L, retry, left, opened)
      case window                                     =>
        val sliding             = window match
          case Algorithm.SlidingWindow(_, _) => true
          case _                             => false
        val index               = time / per
        val left                = per - time % per
        val (current, previous) = entry match
          case Some(Entry(last, State.Window(count, older))) if last / per == index            => (count, older)
          case Some(Entry(last, State.Window(count, _))) if sliding && last / per == index - 1 => (0, count)
          case _                                                                               => (0, 0)
        val remaining           = (window.quota - current - ceil(BigInt(previous) * left, per)).max(0L).toInt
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
