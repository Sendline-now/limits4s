package limits4s.it

import cats.effect.{IO, Resource}
import io.lettuce.core.RedisClient
import io.lettuce.core.api.StatefulRedisConnection
import zio.redis.{CodecSupplier, Redis, RedisConfig}
import zio.{Exit, Runtime, Scope, Task, Unsafe, ZLayer}
import testkit4s.testcontainers.{ContainerService, ContainerSpec, Readiness, Valkey}

private[it] object Servers:
  type Connection = StatefulRedisConnection[String, String]

  private def server(version: String) =
    val spec = ContainerSpec(s"redis:$version-alpine", ports = List(6379), readiness = Readiness.LogLine("(?s).*Ready to accept connections.*"))
    ContainerService(s"redis-$version", spec)(container => Valkey(container.host, container.port(6379)))

  val redis  = server("7.4.12")
  val redis8 = server("8.2.3")

  def run[A](task: Task[A]): IO[A] =
    IO.fromFuture(IO(Unsafe.unsafe { unsafe ?=> Runtime.default.unsafe.runToFuture(task) }))

  def zioConnection(server: Valkey, codec: CodecSupplier = CodecSupplier.utf8): Resource[IO, Redis] =
    Resource.make(run(Scope.make))(scope => run(scope.close(Exit.unit))).evalMap { scope =>
      val layer = (ZLayer.succeed(codec) ++ ZLayer.succeed(RedisConfig(server.host, server.port))) >>> Redis.singleNode
      run(layer.build.provideEnvironment(zio.ZEnvironment[Scope](scope)).map(_.get[Redis]))
    }

  def connect(server: Valkey): Resource[IO, Connection] =
    Resource.make(IO.blocking(RedisClient.create(server.uri)))(client => IO.blocking(client.shutdown())).flatMap { client =>
      Resource.make(IO.blocking(client.connect()))(connection => IO.blocking(connection.close()))
    }
