package limits4s.testkit

import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import java.util.concurrent.{CompletableFuture, CompletionException, ExecutionException, TimeUnit, TimeoutException}

import scala.concurrent.Future
import scala.concurrent.duration.*

import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers

import bridge4s.DelegatingEffect

import limits4s.*

abstract class RuntimeBehavior[F[*]](using runtime: Effect[F]) extends AsyncWordSpec, Matchers:
  protected def execute[A](value: F[A]): Future[A]
  protected def cancel(value: F[Decision], started: F[Unit]): F[Unit]

  private def withSleep(pause: FiniteDuration => F[Unit]): Effect[F] = new DelegatingEffect[F](runtime):
    override def sleep(duration: FiniteDuration): F[Unit] = pause(duration)
    override def monotonic: F[FiniteDuration]             = runtime.pure(Duration.Zero)

  private def counting(store: Store[F], calls: AtomicInteger): Store[F] = new Store[F]:
    def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]] =
      runtime.suspend { calls.incrementAndGet(); store.evaluate(prefix, checks, consume) }
    def reset(prefix: String, check: Check): F[Unit]                                               =
      runtime.suspend { calls.incrementAndGet(); store.reset(prefix, check) }

  private def at(time: AtomicReference[FiniteDuration]): Effect[F] = new DelegatingEffect[F](runtime):
    override def monotonic: F[FiniteDuration] = runtime.delay(time.get())

  private def repeat(times: Int)(call: => F[Decision]): Future[List[Decision]] =
    List.fill(times)(()).foldLeft(Future.successful(List.empty[Decision])) { (previous, _) =>
      previous.flatMap(done => execute(call).map(done :+ _))
    }

  private def allowed(decision: Decision): Boolean = decision match
    case Decision.Allowed(_, false) => true
    case _                          => false

  private def refused(decision: Decision, limit: Limit): Boolean = decision match
    case Decision.Refused(_, blocker, retry, RefusalReason.OverLimit) => blocker.limit == limit && retry > Duration.Zero
    case _                                                            => false

  "A limiter" should {
    "count only failed sign-ins, refuse the eleventh and clear earlier failures on success" in {
      val limiter                                           = Limiter.inMemory[F](ManualClock())
      val signIn                                            = Limit.slidingWindow("sign-in", 10, 15.minutes).onStoreFailure(OnStoreFailure.Refuse)
      val check                                             = signIn.forKey("reader@example.org")
      def signInAttempt(correct: Boolean): Future[Decision] =
        execute(limiter.peek(check)).flatMap { decision =>
          if !allowed(decision) then Future.successful(decision)
          else if correct then execute(limiter.reset(check)).map(_ => decision)
          else execute(limiter.attempt(check))
        }

      for
        first    <- signInAttempt(false)
        success  <- signInAttempt(true)
        failures <- (1 to 10).foldLeft(Future.successful(true)) { (previous, _) =>
                      previous.flatMap(ok => signInAttempt(false).map(result => ok && allowed(result)))
                    }
        denied   <- signInAttempt(false)
      yield
        allowed(first) shouldBe true
        allowed(success) shouldBe true
        failures shouldBe true
        refused(denied, signIn) shouldBe true
    }

    "charge the address and caller together and leave the caller untouched on a refusal" in {
      val limiter = Limiter.inMemory[F](ManualClock())
      val letters = Limit.slidingWindow("letters", 5, 1.hour)
      val callers = Limit.slidingWindow("callers", 30, 1.hour)
      val caller  = callers.forKey("ip")
      for
        sent   <- execute(limiter.attempt(letters.forKey("a", 5), callers.forKey("ip", 5)))
        denied <- execute(limiter.attempt(letters.forKey("a"), caller))
        next   <- execute(limiter.attempt(letters.forKey("b"), caller))
      yield
        allowed(sent) shouldBe true
        refused(denied, letters) shouldBe true
        next.states.map(_.remaining) shouldBe Vector(Some(4), Some(24))
    }

    "share the total visit budget between backends, preserve the per-reader limit and allow on an outage" in {
      val store  = FaultyStore(Store.inMemory[F](ManualClock()))
      val first  = Limiter(store)
      val second = Limiter(store)
      val visits = Limit.tokenBucket("visits", 120, 120, 1.minute)
      val total  = Limit.tokenBucket("total", 6000, 6000, 1.minute)
      val all    = total.forKey("*")
      for
        batch  <- execute(first.attempt(visits.forKey("a", 120), total.forKey("*", 120)))
        denied <- execute(second.attempt(visits.forKey("a"), all))
        rest   <- execute(first.attempt(total.forKey("*", 5880)))
        global <- execute(second.attempt(visits.forKey("b"), all))
        _       = store.fail(IllegalStateException("offline"))
        down   <- execute(first.attempt(visits.forKey("a"), all))
      yield
        allowed(batch) shouldBe true
        refused(denied, visits) shouldBe true
        allowed(rest) shouldBe true
        refused(global, total) shouldBe true
        down shouldBe Decision.Allowed(down.states, true)
    }

    "keep account writes separate from the looser address limit on sign-in" in {
      val limiter = Limiter.inMemory[F](ManualClock())
      val writes  = Limit.fixedWindow("writes", 1, 1.minute)
      val address = Limit.fixedWindow("sign-in-ip", 10, 1.minute).forKey("shared")
      for
        first  <- execute(limiter.attempt(writes.forKey("account-1")))
        denied <- execute(limiter.attempt(writes.forKey("account-1")))
        other  <- execute(limiter.attempt(writes.forKey("account-2")))
        login  <- execute(limiter.attempt(address))
      yield
        allowed(first) shouldBe true
        refused(denied, writes) shouldBe true
        allowed(other) shouldBe true
        login.states.head.remaining shouldBe Some(9)
    }

    "wait for the host's permit within the budget and stop before an excessive wait" in {
      val clock   = ManualClock()
      val effect  = withSleep(duration => runtime.delay(clock.advance(duration)))
      val limiter = Limiter(Store.inMemory[F](clock))(using effect)
      val fetch   = Limit.tokenBucket("fetch", 1, 1, 2.seconds)
      val host    = fetch.forKey("example.org")
      for
        first   <- execute(limiter.await(30.seconds)(host))
        tooSoon <- execute(limiter.await(1999.millis)(host))
        other   <- execute(limiter.await(Duration.Zero)(fetch.forKey("example.net")))
        next    <- execute(limiter.await(2.seconds)(host))
      yield
        allowed(first) shouldBe true
        refused(tooSoon, fetch) shouldBe true
        allowed(other) shouldBe true
        allowed(next) shouldBe true
        clock.now shouldBe ManualClock.Epoch.plusSeconds(2)
    }

    "stop a sleeping await on cancellation without consuming another permit" in {
      val clock   = ManualClock()
      val started = CompletableFuture[Unit]()
      val effect  = withSleep { duration =>
        runtime.flatMap(runtime.delay(started.complete(()): Unit))(_ => runtime.sleep(duration))
      }
      val limiter = Limiter(Store.inMemory[F](clock))(using effect)
      val host    = Limit.tokenBucket("host", 1, 1, 1.hour).forKey("test")
      for
        first <- execute(limiter.attempt(host))
        _     <- execute(cancel(limiter.await(2.hours)(host), runtime.fromCompletableFuture(started.orTimeout(5, TimeUnit.SECONDS))))
        _      = clock.advance(1.hour)
        next  <- execute(limiter.attempt(host))
      yield
        allowed(first) shouldBe true
        started.isDone shouldBe true
        allowed(next) shouldBe true
    }

    "surface the cause of failed futures and their timeouts without a wrapper" in {
      val error                                                         = IllegalStateException("failed command")
      def failure(future: => CompletableFuture[Int]): Future[Throwable] =
        execute(runtime.handleErrorWith(runtime.map(runtime.fromCompletableFuture(future))(_ => (IllegalStateException("unexpected success"): Throwable)))(runtime.pure))
      for
        direct     <- failure(CompletableFuture.failedFuture(error))
        completion <- failure(CompletableFuture.failedFuture(CompletionException(error)))
        execution  <- failure(CompletableFuture.failedFuture(ExecutionException(error)))
        timeout    <- failure(CompletableFuture[Int]().orTimeout(2, TimeUnit.MILLISECONDS))
      yield
        direct shouldBe error
        completion shouldBe error
        execution shouldBe error
        timeout shouldBe a[TimeoutException]
    }

    "leave a store alone after three timeouts in a row, try it once per pause and use it again when it answers" in {
      val time    = AtomicReference[FiniteDuration](1.hour)
      val calls   = AtomicInteger()
      val events  = new java.util.concurrent.ConcurrentLinkedQueue[LimiterEvent]()
      val faulty  = FaultyStore(Store.inMemory[F](ManualClock()))
      val config  = LimiterConfig.default[F].withTimeoutPause(2.seconds).withObserver(LimiterObserver[F](event => runtime.delay(events.add(event): Unit)))
      val limiter = Limiter(counting(faulty, calls), config)(using at(time))
      val open    = Limit.fixedWindow("open", 5, 1.minute).forKey("k")
      val closed  = Limit.fixedWindow("closed", 5, 1.minute).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
      faulty.stall(2.millis)
      for
        _       <- repeat(3)(limiter.attempt(open))
        _        = calls.get shouldBe 3
        _       <- execute(limiter.attempt(open))
        _        = calls.get shouldBe 4
        paused  <- repeat(5)(limiter.attempt(open))
        refused <- execute(limiter.attempt(open, closed))
        _        = calls.get shouldBe 4
        _        = time.set(1.hour + 2.seconds)
        _       <- repeat(5)(limiter.attempt(open))
        _        = calls.get shouldBe 5
        _        = faulty.recover()
        still   <- execute(limiter.attempt(open))
        _        = time.set(1.hour + 4.seconds)
        back    <- repeat(3)(limiter.attempt(open))
      yield
        paused.foreach(_ should matchPattern { case Decision.Allowed(_, true) => })
        refused should matchPattern { case Decision.Refused(_, _, _, RefusalReason.StoreUnavailable) => }
        still should matchPattern { case Decision.Allowed(_, true) => }
        back.map(_.states.head.remaining) shouldBe List(Some(4), Some(3), Some(2))
        calls.get shouldBe 8
        events.toArray.count { case _: LimiterEvent.StoreError => true; case _ => false } shouldBe 5
        events.toArray.count { case _: LimiterEvent.StoreDuration => true; case _ => false } shouldBe 8
    }

    "keep asking a store that fails at once, one that times out now and then, and any store when the pause is off" in {
      val time                                                    = AtomicReference[FiniteDuration](1.hour)
      val check                                                   = Limit.fixedWindow("open", 100, 1.minute).forKey("k")
      def setup(config: LimiterConfig[F] = LimiterConfig.default) =
        val calls  = AtomicInteger()
        val faulty = FaultyStore(Store.inMemory[F](ManualClock()))
        (faulty, calls, Limiter(counting(faulty, calls), config)(using at(time)))
      val (broken, brokenCalls, onBroken)                         = setup()
      val (shaky, shakyCalls, onShaky)                            = setup()
      val (frozen, frozenCalls, onFrozen)                         = setup(LimiterConfig.default[F].withTimeoutPause(Duration.Zero))
      broken.fail(IllegalStateException("no permission"))
      frozen.stall(2.millis)
      def twoTimeoutsAndAnAnswer: Future[Decision]                =
        shaky.stall(2.millis)
        repeat(2)(onShaky.attempt(check)).flatMap { _ =>
          shaky.recover()
          execute(onShaky.attempt(check))
        }
      for
        _       <- repeat(10)(onBroken.attempt(check))
        _       <- repeat(10)(onFrozen.attempt(check))
        _       <- twoTimeoutsAndAnAnswer
        _       <- twoTimeoutsAndAnAnswer
        settled <- twoTimeoutsAndAnAnswer
      yield
        brokenCalls.get shouldBe 10
        frozenCalls.get shouldBe 10
        shakyCalls.get shouldBe 9
        allowed(settled) shouldBe true
    }

    "send a reset during a pause and end the pause when it succeeds" in {
      val calls   = AtomicInteger()
      val faulty  = FaultyStore(Store.inMemory[F](ManualClock()))
      val limiter = Limiter(counting(faulty, calls))(using at(AtomicReference(1.hour)))
      val check   = Limit.fixedWindow("open", 5, 1.minute).forKey("k")
      faulty.stall(2.millis)
      for
        _      <- repeat(6)(limiter.attempt(check))
        _       = calls.get shouldBe 4
        failed <- execute(limiter.reset(check)).failed
        _       = faulty.recover()
        _      <- execute(limiter.reset(check))
        back   <- execute(limiter.attempt(check))
      yield
        failed shouldBe a[TimeoutException]
        allowed(back) shouldBe true
        calls.get shouldBe 7
    }

    "report no decision or store failure when canceled during a stalled call" in {
      val started  = CompletableFuture[Unit]()
      val events   = new java.util.concurrent.ConcurrentLinkedQueue[LimiterEvent]()
      val returned = new java.util.concurrent.atomic.AtomicBoolean()
      val tracked  = new DelegatingEffect[F](runtime):
        override def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A] = runtime.fromCompletableFuture {
          val pending = future
          started.complete(()): Unit
          pending
        }
      val store    = new FaultyStore(Store.inMemory[F](ManualClock()))(using tracked)
      store.stall(10.seconds)
      val observer = LimiterObserver[F](event => runtime.delay(events.add(event): Unit))
      val limiter  = Limiter(store, LimiterConfig.default[F].withObserver(observer))
      val attempt  = runtime.map(limiter.attempt(Limit.fixedWindow("offline", 1, 1.second).forKey("k"))) { decision =>
        returned.set(true)
        decision
      }
      execute(cancel(attempt, runtime.fromCompletableFuture(started.orTimeout(5, TimeUnit.SECONDS)))).map { _ =>
        returned.get shouldBe false
        events.isEmpty shouldBe true
      }
    }

    "raise duplicate checks and negative budgets only when running the effect" in {
      val limiter = Limiter.inMemory[F]
      val check   = Limit.fixedWindow("once", 1, 1.second).forKey("key")
      val calls   = List(limiter.attempt(check, check), limiter.peek(check, check), limiter.await((-1).second)(check))
      Future.sequence(calls.map(value => execute(value).failed)).map(errors => all(errors) shouldBe a[IllegalArgumentException])
    }

    "wait for all permits together and debit each exactly once" in {
      val clock   = ManualClock()
      val effect  = withSleep(duration => runtime.delay(clock.advance(duration)))
      val limiter = Limiter(Store.inMemory[F](clock))(using effect)
      val host    = Limit.tokenBucket("host", 1, 1, 1.second).forKey("a")
      val total   = Limit.tokenBucket("total", 1, 1, 3.seconds).forKey("*")
      for
        _       <- execute(limiter.attempt(total))
        refused <- execute(limiter.await(2.seconds)(host, total))
        free    <- execute(limiter.peek(host))
        next    <- execute(limiter.await(3.seconds)(host, total))
      yield
        refused.states.map(_.remaining) shouldBe Vector(Some(1), Some(0))
        free.states.head.remaining shouldBe Some(1)
        next.states.map(_.remaining) shouldBe Vector(Some(0), Some(0))
        clock.now shouldBe ManualClock.Epoch.plusSeconds(3)
    }

    "keep exceptions thrown in map, flatMap and suspend in the error channel" in {
      val boom                          = IllegalArgumentException("broken callback")
      def capture(test: F[Int]): F[Int] = runtime.handleErrorWith(test)(e => if e eq boom then runtime.pure(42) else runtime.raiseError(e))
      for
        mapped    <- execute(capture(runtime.map(runtime.pure(1))(_ => throw boom)))
        bound     <- execute(capture(runtime.flatMap(runtime.pure(1))(_ => throw boom)))
        suspended <- execute(capture(runtime.suspend(throw boom)))
      yield (mapped, bound, suspended) shouldBe (42, 42, 42)
    }

    "defer creating futures, complete from callbacks and turn a timeout into a closed decision" in {
      val created  = new java.util.concurrent.atomic.AtomicBoolean()
      val task     = runtime.fromCompletableFuture {
        created.set(true)
        CompletableFuture.completedFuture(42)
      }
      created.get shouldBe false
      val store    = FaultyStore(Store.inMemory[F](ManualClock()))
      val events   = new java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
      val observer = LimiterObserver[F] {
        case LimiterEvent.StoreError(_, _, error) => runtime.delay(events.add(error): Unit)
        case _                                    => runtime.pure(())
      }
      val limiter  = Limiter(store, LimiterConfig.default[F].withObserver(observer).withFailureRetryAfter(7.seconds))
      val check    = Limit.fixedWindow("sensitive", 1, 1.second).onStoreFailure(OnStoreFailure.Refuse).forKey("k")
      store.stall(2.millis)
      for
        value    <- execute(task)
        decision <- execute(limiter.await(10.seconds)(check))
      yield
        value shouldBe 42
        events.element() shouldBe a[TimeoutException]
        decision shouldBe Decision.Refused(decision.states, decision.states.head, 7.seconds, RefusalReason.StoreUnavailable)
    }
  }
end RuntimeBehavior
