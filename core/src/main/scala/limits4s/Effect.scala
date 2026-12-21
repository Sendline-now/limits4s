package limits4s

import java.util.concurrent.{CompletableFuture, CompletionException, ExecutionException}

import scala.concurrent.duration.*
import scala.annotation.implicitNotFound

@implicitNotFound(
  "No Effect[${F}]. Import `limits4s.runtime.cats.CatsInstances.given` (any F with cats.effect.Async), " +
    "`limits4s.runtime.zio.ZioInstances.given` (zio.Task), `limits4s.runtime.kyo.KyoInstances.given` (limits4s.runtime.kyo.KIO) or " +
    "`limits4s.runtime.rapid.RapidInstances.given` (rapid.Task)."
)
trait Effect[F[*]]:
  def pure[A](a: A): F[A]
  def delay[A](a: => A): F[A]
  def map[A, B](fa: F[A])(f: A => B): F[B]
  def flatMap[A, B](fa: F[A])(f: A => F[B]): F[B]
  def raiseError[A](error: Throwable): F[A]
  def handleErrorWith[A](fa: F[A])(f: Throwable => F[A]): F[A]
  def suspend[A](fa: => F[A]): F[A]
  def sleep(duration: FiniteDuration): F[Unit]
  def fromCompletableFuture[A](future: => CompletableFuture[A]): F[A]

  def monotonic: F[FiniteDuration] = delay(System.nanoTime().nanos)

private[limits4s] object FutureFailure:
  @scala.annotation.tailrec
  def cause(error: Throwable): Throwable = error match
    case _: CompletionException | _: ExecutionException =>
      Option(error.getCause) match
        case Some(inner) if inner ne error => cause(inner)
        case _                             => error
    case _                                              => error
