package limits4s.internal

import java.util.concurrent.atomic.AtomicReference

import scala.annotation.tailrec
import scala.concurrent.duration.*

private[limits4s] final class StorePause(length: FiniteDuration):
  import StorePause.*

  private val state = AtomicReference[State](State.Up(0L, 0))

  def round: Long = state.get().round

  def up: Option[Long] = state.get() match
    case State.Up(round, _) => Some(round)
    case State.Down(_, _)   => None

  @tailrec
  def enter(now: FiniteDuration): Option[Long] = state.get() match
    case State.Up(round, _)              => Some(round)
    case down @ State.Down(round, tried) =>
      if tried.exists(last => now - last < length) then None
      else if state.compareAndSet(down, State.Down(round, Some(now))) then Some(round)
      else enter(now)

  @tailrec
  def answered(round: Long): Unit = state.get() match
    case up @ State.Up(current, timeouts) if timeouts > 0 => if !state.compareAndSet(up, State.Up(current, 0)) then answered(round)
    case down @ State.Down(`round`, _)                    => if !state.compareAndSet(down, State.Up(round + 1, 0)) then answered(round)
    case _                                                => ()

  @tailrec
  def timedOut(round: Long): Unit = state.get() match
    case up @ State.Up(`round`, timeouts) if length > Duration.Zero =>
      val next = if timeouts + 1 >= Timeouts then State.Down(round + 1, None) else State.Up(round + 1, timeouts + 1)
      if !state.compareAndSet(up, next) then timedOut(round)
    case _                                                          => ()

private[limits4s] object StorePause:
  val Timeouts: Int = 3

  private enum State:
    def round: Long
    case Up(override val round: Long, timeouts: Int)
    case Down(override val round: Long, tried: Option[FiniteDuration])
