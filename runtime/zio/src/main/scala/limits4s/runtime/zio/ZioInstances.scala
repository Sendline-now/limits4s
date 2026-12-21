package limits4s.runtime.zio

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import zio.{Clock, Duration, Task, ZIO}

import limits4s.{Effect, FutureFailure}

object ZioInstances:
  given taskEffect: Effect[Task] = new Effect[Task]:
    def pure[A](a: A): Task[A]                                             = ZIO.succeed(a)
    def delay[A](a: => A): Task[A]                                         = ZIO.attempt(a)
    def map[A, B](fa: Task[A])(f: A => B): Task[B]                         = fa.flatMap(a => ZIO.attempt(f(a)))
    def flatMap[A, B](fa: Task[A])(f: A => Task[B]): Task[B]               = fa.flatMap(a => ZIO.suspend(f(a)))
    def raiseError[A](error: Throwable): Task[A]                           = ZIO.fail(error)
    def handleErrorWith[A](fa: Task[A])(f: Throwable => Task[A]): Task[A]  = fa.catchAll(error => ZIO.suspend(f(error)))
    def suspend[A](fa: => Task[A]): Task[A]                                = ZIO.suspend(fa)
    def sleep(duration: FiniteDuration): Task[Unit]                        = ZIO.sleep(Duration.fromScala(duration))
    def fromCompletableFuture[A](future: => CompletableFuture[A]): Task[A] = ZIO.fromCompletionStage(future).mapError(FutureFailure.cause)
    override def monotonic: Task[FiniteDuration]                           = Clock.nanoTime.map(FiniteDuration(_, java.util.concurrent.TimeUnit.NANOSECONDS))
