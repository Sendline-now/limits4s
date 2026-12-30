package limits4s.script

import java.util.HexFormat
import java.security.MessageDigest
import java.nio.charset.StandardCharsets

import scala.io.Source
import scala.util.Using
import scala.concurrent.duration.*

import limits4s.*
import limits4s.script.internal.ScriptStoreImpl

trait ScriptClient[F[*]]:
  def evalSha(digest: String, keys: Vector[String], args: Vector[String]): F[Option[Vector[Long]]]
  def eval(script: String, keys: Vector[String], args: Vector[String]): F[Vector[Long]]
  def delete(key: String): F[Unit]

final class ScriptConfig private (val timeout: FiniteDuration, val clock: Option[TimeSource], val keyEncoding: KeyEncoding):
  require(timeout > Duration.Zero, "timeout must be positive")
  def withTimeout(value: FiniteDuration): ScriptConfig  = new ScriptConfig(value, clock, keyEncoding)
  def withClock(value: TimeSource): ScriptConfig        = new ScriptConfig(timeout, Some(value), keyEncoding)
  def withKeyEncoding(value: KeyEncoding): ScriptConfig = new ScriptConfig(timeout, clock, value)

object ScriptConfig:
  val default: ScriptConfig = new ScriptConfig(250.millis, None, KeyEncoding.Plain)

object ScriptStore:
  private[limits4s] lazy val script = Using.resource(Source.fromResource("limits4s/limits.lua", getClass.getClassLoader)(using scala.io.Codec.UTF8))(_.mkString)
  private[limits4s] lazy val digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(script.getBytes(StandardCharsets.UTF_8)))

  def apply[F[*]: Effect](client: ScriptClient[F], config: ScriptConfig = ScriptConfig.default): Store[F] =
    new ScriptStoreImpl(client, config)
