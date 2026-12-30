package limits4s

import java.util.concurrent.{CountDownLatch, Executors, TimeUnit}

import scala.concurrent.duration.*

import org.scalatest.wordspec.AnyWordSpec
import org.scalatest.matchers.should.Matchers

import limits4s.internal.StorePause

final class StorePauseSpec extends AnyWordSpec, Matchers:

  private def down(length: FiniteDuration = 1.second): StorePause =
    val pause = StorePause(length)
    (1 to StorePause.Timeouts).foreach(_ => pause.timedOut(pause.round))
    pause

  "A pause" should {
    "let one of many callers through at a time" in {
      val pause = down()
      val pool  = Executors.newFixedThreadPool(8)
      try
        List(5.seconds, 6.seconds, 7.seconds).foreach { now =>
          val start  = CountDownLatch(1)
          val passed = List.fill(64)(pool.submit { () => start.await(); pause.enter(now).isDefined })
          start.countDown()
          passed.count(_.get(5, TimeUnit.SECONDS)) shouldBe 1
        }
      finally pool.shutdownNow(): Unit
    }

    "take timeouts of calls that overlapped for one" in {
      val pause = StorePause(1.second)
      (1 to 2).foreach { _ =>
        val together = pause.round
        (1 to 20).foreach(_ => pause.timedOut(together))
      }
      pause.up shouldBe defined
      pause.timedOut(pause.round)
      pause.up shouldBe None
    }

    "begin the count again after any answer, even to a call from before the timeouts" in {
      val pause = StorePause(1.second)
      val early = pause.round
      (1 to 2).foreach(_ => pause.timedOut(pause.round))
      pause.answered(early)
      (1 to 2).foreach(_ => pause.timedOut(pause.round))
      pause.up shouldBe defined
    }

    "try again a pause later when the caller who was let through never comes back" in {
      val pause = down()
      pause.enter(10.seconds) shouldBe defined
      pause.enter(10999.millis) shouldBe None
      pause.enter(11.seconds) shouldBe defined
    }

    "ignore what calls from before it began have to say" in {
      val pause = StorePause(1.second)
      val early = pause.round
      (1 to 3).foreach(_ => pause.timedOut(pause.round))
      pause.up shouldBe None
      pause.answered(early)
      pause.up shouldBe None
      pause.enter(1.second).foreach(pause.answered)
      (1 to 5).foreach(_ => pause.timedOut(early))
      pause.up shouldBe defined
    }

    "last no time at all when it is off" in {
      down(Duration.Zero).up shouldBe defined
      an[IllegalArgumentException] should be thrownBy LimiterConfig.default[scala.util.Try].withTimeoutPause((-1).second)
    }
  }
