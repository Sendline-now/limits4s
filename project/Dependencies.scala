import sbt.*

object Dependencies {

  object Versions {
    val scala3     = "3.9.0"
    val scala3Next = "3.10.1"

    val catsEffect3       = "3.7.2"
    val catsEffectTesting = "1.8.0"

    val bridge4s = "1.0.1"

    val ox = "1.1.3"

    val tapir     = "1.14.5"
    val http4s    = "0.23.39"
    val metrics4s = "3.0.0"
    val sttp      = "4.2.0"

    val netty      = "4.1.142.Final"
    val reactor    = "3.8.10"
    val lettuce    = "6.8.2.RELEASE"
    val zioRedis   = "1.3.3"
    val redis4cats = "2.0.6"
    val testkit4s  = "0.2.1"
    val scalatest  = "3.2.20"
  }

  object Lettuce {
    val core    = "io.lettuce"        % "lettuce-core" % Versions.lettuce
    val netty   = Seq("netty-common", "netty-handler", "netty-transport", "netty-resolver-dns").map("io.netty" % _ % Versions.netty)
    val reactor = "io.projectreactor" % "reactor-core" % Versions.reactor
  }

  object Cats {
    val catsEffect3        = "org.typelevel" %% "cats-effect"                   % Versions.catsEffect3
    val catsEffect3Testing = "org.typelevel" %% "cats-effect-testing-scalatest" % Versions.catsEffectTesting
  }

  object Bridge4s {
    val core  = "now.sendline" %% "bridge4s-core"  % Versions.bridge4s
    val cats  = "now.sendline" %% "bridge4s-cats"  % Versions.bridge4s
    val zio   = "now.sendline" %% "bridge4s-zio"   % Versions.bridge4s
    val kyo   = "now.sendline" %% "bridge4s-kyo"   % Versions.bridge4s
    val rapid = "now.sendline" %% "bridge4s-rapid" % Versions.bridge4s
    val ox    = "now.sendline" %% "bridge4s-ox"    % Versions.bridge4s
  }

  object Zio {
    val redis = "dev.zio" %% "zio-redis" % Versions.zioRedis
  }

  object Ox {
    val core = "com.softwaremill.ox" %% "core" % Versions.ox
  }

  object Tapir {
    val server       = "com.softwaremill.sttp.tapir" %% "tapir-server"        % Versions.tapir
    val circe        = "com.softwaremill.sttp.tapir" %% "tapir-json-circe"    % Versions.tapir
    val http4sServer = "com.softwaremill.sttp.tapir" %% "tapir-http4s-server" % Versions.tapir % Test
  }

  object Http4s {
    val server = "org.http4s" %% "http4s-server" % Versions.http4s
    val client = "org.http4s" %% "http4s-client" % Versions.http4s
  }

  object Metrics4s {
    val core    = "now.sendline" %% "metrics4s-core"    % Versions.metrics4s
    val cats    = "now.sendline" %% "metrics4s-cats"    % Versions.metrics4s % Test
    val grafana = "now.sendline" %% "metrics4s-grafana" % Versions.metrics4s
    val testkit = "now.sendline" %% "metrics4s-testkit" % Versions.metrics4s % Test
  }

  object Sttp {
    val core = "com.softwaremill.sttp.client4" %% "core" % Versions.sttp
    val cats = "com.softwaremill.sttp.client4" %% "cats" % Versions.sttp % Test
  }

  object Redis4Cats {
    val effects = "dev.profunktor" %% "redis4cats-effects" % Versions.redis4cats
  }

  object IntegrationTesting {
    val testcontainers = "now.sendline" %% "testkit4s-testcontainers" % Versions.testkit4s % Test
    val scalatest      = "now.sendline" %% "testkit4s-scalatest"      % Versions.testkit4s % Test
  }

  object Testing {
    val scalatest = "org.scalatest" %% "scalatest" % Versions.scalatest % Test

    val all: Seq[ModuleID] = Seq(scalatest)
  }

}
