package limits4s.runtime.kyo

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.FiniteDuration

import kyo.*

import limits4s.{Effect, FutureFailure}

type KIO[A] = A < (Async & Abort[Throwable])

object KyoInstances:
  given kyoEffect: Effect[KIO] = new Effect[KIO]:
    def pure[A](a: A): KIO[A]                                             = a
    def delay[A](a: => A): KIO[A]                                         = Sync.defer(Abort.catching[Throwable](a))
    def map[A, B](fa: KIO[A])(f: A => B): KIO[B]                          = Sync.defer(fa.map(a => Abort.catching[Throwable](f(a))))
    def flatMap[A, B](fa: KIO[A])(f: A => KIO[B]): KIO[B]                 = Sync.defer(fa.map(a => Abort.catching[Throwable](f(a))))
    def raiseError[A](error: Throwable): KIO[A]                           = Abort.fail(error)
    def handleErrorWith[A](fa: KIO[A])(f: Throwable => KIO[A]): KIO[A]    = Abort.recover[Throwable](e => suspend(f(e)), e => suspend(f(e)))(fa)
    def suspend[A](fa: => KIO[A]): KIO[A]                                 = Sync.defer(Abort.catching[Throwable](fa))
    def sleep(duration: FiniteDuration): KIO[Unit]                        = Async.sleep(Duration.fromScala(duration))
    def fromCompletableFuture[A](future: => CompletableFuture[A]): KIO[A] =
      handleErrorWith(suspend(Async.fromCompletableFuture(future)))(error => raiseError(FutureFailure.cause(error)))
