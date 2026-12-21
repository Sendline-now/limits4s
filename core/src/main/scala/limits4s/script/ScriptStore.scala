package limits4s.script

import java.util.HexFormat
import java.security.MessageDigest
import java.nio.charset.StandardCharsets

import scala.io.Source
import scala.util.Using

import limits4s.*
import limits4s.script.internal.ScriptStoreImpl

trait ScriptClient[F[*]]:
  def evalSha(digest: String, keys: Vector[String], args: Vector[String]): F[Option[Vector[Long]]]
  def eval(script: String, keys: Vector[String], args: Vector[String]): F[Vector[Long]]
  def delete(key: String): F[Unit]

final class ScriptConfig private (val clock: Option[Clock], val keyEncoding: KeyEncoding):
  def withClock(value: Clock): ScriptConfig             = new ScriptConfig(Some(value), keyEncoding)
  def withKeyEncoding(value: KeyEncoding): ScriptConfig = new ScriptConfig(clock, value)

object ScriptConfig:
  val default: ScriptConfig = new ScriptConfig(None, KeyEncoding.Plain)

object ScriptStore:
  private[limits4s] lazy val script = Using.resource(Source.fromResource("limits4s/limits.lua", getClass.getClassLoader)(using scala.io.Codec.UTF8))(_.mkString)
  private[limits4s] lazy val digest = HexFormat.of().formatHex(MessageDigest.getInstance("SHA-1").digest(script.getBytes(StandardCharsets.UTF_8)))

  def apply[F[*]: Effect](client: ScriptClient[F], config: ScriptConfig = ScriptConfig.default): Store[F] =
    new ScriptStoreImpl(client, config)
