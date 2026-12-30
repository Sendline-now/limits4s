package limits4s

import java.util.concurrent.CompletableFuture

import scala.annotation.tailrec
import scala.concurrent.duration.*
import scala.util.{Failure, Success, Try}

import bridge4s.{ExitCase, Fiber}

private[limits4s] object Immediate:
  given immediate: Effect[Try] = new Effect[Try]:
    def pure[A](a: A): Try[A]                                             = Success(a)
    def delay[A](a: => A): Try[A]                                         = Try(a)
    def map[A, B](fa: Try[A])(f: A => B): Try[B]                          = fa.map(f)
    def flatMap[A, B](fa: Try[A])(f: A => Try[B]): Try[B]                 = fa.flatMap(f)
    def raiseError[A](error: Throwable): Try[A]                           = Failure(error)
    def handleErrorWith[A](fa: Try[A])(f: Throwable => Try[A]): Try[A]    = fa.recoverWith { case e => f(e) }
    override def suspend[A](fa: => Try[A]): Try[A]                        = Try(fa).flatten
    def sleep(duration: FiniteDuration): Try[Unit]                        = throw AssertionError("unexpected sleep")
    def fromCompletableFuture[A](future: => CompletableFuture[A]): Try[A] = throw AssertionError("unexpected future")
    def race[A, B](first: Try[A], second: Try[B]): Try[Either[A, B]]      = throw AssertionError("unexpected race")
    def start[A](fa: Try[A]): Try[Fiber[Try, A]]                          = throw AssertionError("unexpected fiber")
    def uncancelable[A](fa: Try[A]): Try[A]                               = fa
    def interruptible[A](body: => A): Try[A]                              = Try(body)

    def tailRecM[A, B](initial: A)(f: A => Try[Either[A, B]]): Try[B] =
      @tailrec
      def loop(state: A): Try[B] =
        suspend(f(state)) match
          case Success(Left(next))   => loop(next)
          case Success(Right(value)) => Success(value)
          case Failure(error)        => Failure(error)
      loop(initial)

    def guaranteeCase[A](fa: Try[A])(finalizer: ExitCase => Try[Unit]): Try[A] =
      fa.transform(a => finalizer(ExitCase.Succeeded).map(_ => a), error => runFinalizer(ExitCase.Errored(error), finalizer).flatMap(_ => fa))

    def bracketCase[A, B](acquire: Try[A])(use: A => Try[B])(release: (A, ExitCase) => Try[Unit]): Try[B] =
      acquire.flatMap(a => guaranteeCase(suspend(use(a)))(exitCase => release(a, exitCase)))
