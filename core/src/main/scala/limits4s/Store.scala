package limits4s

import java.time.Instant
import java.util.HexFormat
import java.security.MessageDigest
import java.nio.charset.StandardCharsets

import scala.concurrent.duration.FiniteDuration

import limits4s.internal.InMemoryStoreImpl

trait TimeSource:
  def now: Instant

object TimeSource:
  val system: TimeSource = new TimeSource:
    def now: Instant = Instant.now()

enum KeyEncoding:
  case Plain, Sha256

  def encode(key: String): String = this match
    case Plain  => key
    case Sha256 => HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(key.getBytes(StandardCharsets.UTF_8)))

trait Store[F[*]]:
  def evaluate(prefix: String, checks: Vector[Check], consume: Boolean): F[Vector[Store.Result]]
  def reset(prefix: String, check: Check): F[Unit]

object Store:
  final case class Result(remaining: Int, resetAfter: FiniteDuration, retryAfter: FiniteDuration)

  private[limits4s] def keyOf(prefix: String, check: Check, encoding: KeyEncoding): String =
    s"$prefix:${check.limit.name}:${check.limit.algorithm.counter}:${encoding.encode(check.key)}"

  def inMemory[F[*]: Effect](clock: TimeSource = TimeSource.system, encoding: KeyEncoding = KeyEncoding.Plain): Store[F] =
    new InMemoryStoreImpl(clock, encoding)
