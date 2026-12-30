package limits4s.testkit

import java.time.Instant
import java.util.concurrent.atomic.AtomicReference

import scala.concurrent.duration.FiniteDuration

import limits4s.TimeSource

final class ManualClock(initial: Instant) extends TimeSource:
  private val current                         = AtomicReference(initial)
  def now: Instant                            = current.get()
  def set(instant: Instant): Unit             = current.set(instant)
  def advance(duration: FiniteDuration): Unit = current.updateAndGet(_.plusNanos(duration.toNanos)): Unit

object ManualClock:
  val Epoch: Instant                               = Instant.parse("2026-01-01T00:00:00Z")
  def apply(initial: Instant = Epoch): ManualClock = new ManualClock(initial)
