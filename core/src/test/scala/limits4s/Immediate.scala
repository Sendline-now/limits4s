package limits4s

import java.util.concurrent.CompletableFuture

import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

private[limits4s] object Immediate:
  given immediate: Effect[Try] = new Effect[Try]:
    def pure[A](a: A): Try[A]                                             = Success(a)
    def delay[A](a: => A): Try[A]                                         = Try(a)
    def map[A, B](fa: Try[A])(f: A => B): Try[B]                          = fa.map(f)
    def flatMap[A, B](fa: Try[A])(f: A => Try[B]): Try[B]                 = fa.flatMap(f)
    def raiseError[A](error: Throwable): Try[A]                           = Failure(error)
    def handleErrorWith[A](fa: Try[A])(f: Throwable => Try[A]): Try[A]    = fa.recoverWith { case e => f(e) }
    def suspend[A](fa: => Try[A]): Try[A]                                 = Try(fa).flatten
    def sleep(duration: FiniteDuration): Try[Unit]                        = throw AssertionError("unexpected sleep")
    def fromCompletableFuture[A](future: => CompletableFuture[A]): Try[A] = throw AssertionError("unexpected future")
