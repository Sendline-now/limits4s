import Dependencies.Versions

lazy val requiredJdk = 25

lazy val binaryCompatibleWith = Set("1.0.0")

lazy val checkedJdk: Int = {
  val running = sys.props.getOrElse("java.specification.version", "unknown")
  val major   = running.split('.').headOption.flatMap(_.toIntOption).getOrElse(0)

  if (major < requiredJdk) {
    sys.error(
      s"limits4s requires JDK $requiredJdk or newer; this build is running on JDK $running. " +
        "kyo ships Java 25 class files, so limits4s-kyo cannot be compiled by an older JDK. " +
        "Point JAVA_HOME at a JDK 25 install (`cs java --jvm 25`, or `brew install openjdk@25`) and retry."
    )
  }

  major
}

Global / onLoad := {
  val _ = checkedJdk
  (Global / onLoad).value
}

lazy val olderJdk: Option[File] = sys.env.get("LIMITS4S_TEST_JAVA_HOME").map(file)

lazy val olderJdkSettings = olderJdk.toSeq.flatMap { home =>
  Seq(
    Test / fork     := true,
    Test / javaHome := Some(home),
  )
}

lazy val sourceLevel = settingKey[String]("Scala -source level the build compiles against")

lazy val checkVulnerabilities = taskKey[Unit]("ask osv.dev about every dependency the published modules bring in")

lazy val publishedDependencies = Def.task {
  val modules = update.value.configuration(ConfigRef("runtime")).toSeq.flatMap(_.modules).filterNot(_.evicted).map(_.module)
  val own     = organization.value

  if ((publish / skip).value) Nil
  else
    modules
      .filterNot(module => module.organization == own && module.name.startsWith("limits4s"))
      .map(module => Vulnerabilities.Coordinates(s"${module.organization}:${module.name}", module.revision))
}

lazy val dockerHost = Test / envVars ++= sys.env.get("DOCKER_HOST").map("DOCKER_HOST" -> _).toMap

lazy val commonSettings = olderJdkSettings ++ Seq(
  organization           := "now.sendline",
  organizationName       := "Sendline",
  organizationHomepage   := Some(uri("https://oss.sendline.now/")),
  homepage               := Some(uri("https://oss.sendline.now/limits4s/")),
  description            := "Atomic rate limits for Scala 3 with in-memory and Valkey and Redis stores",
  version                := "1.1.0",
  versionScheme          := Some("semver-spec"),
  scalaVersion           := Versions.scala3,
  parallelExecution      := true,
  publishMavenStyle      := true,
  Test / publishArtifact := false,
  licenses               := List(License.Apache2),
  pomIncludeRepository   := { _ => false },
  publishTo              := localStaging.value,
  scmInfo                := Some(
    ScmInfo(
      uri("https://github.com/sendline-now/limits4s"),
      "git@github.com:sendline-now/limits4s.git",
    )
  ),
  developers             := List(
    Developer(
      "shadowsmind",
      "Alexandr Oshlakov",
      "shadowsmind.dev@gmail.com",
      uri("https://github.com/shadowsmind"),
    )
  ),
  libraryDependencies ++= Dependencies.Testing.all,
  exportJars             := false,
  sourceLevel            := "3.9",
  scalacOptions ++= Seq(
    "-encoding",
    "UTF-8",
    "-java-output-version",
    "17",
    s"-source:${sourceLevel.value}",
    "-deprecation",
    "-feature",
    "-unchecked",
    "-Xcheck-macros",
    "-Wunused:all",
    "-Wvalue-discard",
    "-WunstableInlineAccessors",
    "-Wshadow:all",
    "-Winfer-union",
    "-Wimplausible-patterns",
    "-Wrecurse-with-default",
  ),
  scalacOptions ++= (if (sourceLevel.value == "future") Nil else Seq("-Werror", "-Wconf:msg=@nowarn annotation does not suppress any warnings:s")),
  credentials ++= Seq(Path.userHome / ".sbt" / "sonatype_credentials").filter(_.isFile).map(Credentials(_)),
  mimaPreviousArtifacts  := binaryCompatibleWith.map(version => organization.value %% moduleName.value % version),
)

lazy val unpublished = Seq(publish / skip := true, mimaPreviousArtifacts := Set.empty)

lazy val core = project
  .in(file("core"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-core",
    libraryDependencies += Dependencies.Bridge4s.core,
  )

lazy val testkit = project
  .in(file("testkit"))
  .settings(commonSettings)
  .settings(name := "limits4s-testkit")
  .dependsOn(core % "compile->compile;test->test")

lazy val cats = project
  .in(file("runtime/cats"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-cats",
    libraryDependencies ++= Seq(
      Dependencies.Bridge4s.cats,
      Dependencies.Cats.catsEffect3        % Test,
      Dependencies.Cats.catsEffect3Testing % Test,
    ),
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val zio = project
  .in(file("runtime/zio"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-zio",
    libraryDependencies += Dependencies.Bridge4s.zio,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val kyo = project
  .in(file("runtime/kyo"))
  .settings(commonSettings)
  .settings(
    name                  := "limits4s-kyo",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies += Dependencies.Bridge4s.kyo,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val rapid = project
  .in(file("runtime/rapid"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-rapid",
    libraryDependencies += Dependencies.Bridge4s.rapid,
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val ox = project
  .in(file("runtime/ox"))
  .settings(commonSettings)
  .settings(
    name                  := "limits4s-ox",
    mimaPreviousArtifacts := Set.empty,
    libraryDependencies ++= Seq(Dependencies.Bridge4s.ox, Dependencies.Ox.core),
  )
  .dependsOn(core, testkit % "test->compile;test->test")

lazy val lettuce = project
  .in(file("store/lettuce"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-lettuce",
    libraryDependencies ++= Dependencies.Lettuce.core +: Dependencies.Lettuce.reactor +: Dependencies.Lettuce.netty,
  )
  .dependsOn(core)

lazy val zioRedis = project
  .in(file("store/zio-redis"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-zio-redis",
    libraryDependencies += Dependencies.Zio.redis,
  )
  .dependsOn(core)

lazy val integrationSettings = commonSettings ++ Seq(
  libraryDependencies ++= Seq(Dependencies.Cats.catsEffect3 % Test, Dependencies.Cats.catsEffect3Testing % Test)
)

lazy val tapir = project
  .in(file("integrations/tapir"))
  .settings(integrationSettings)
  .settings(
    name := "limits4s-tapir",
    libraryDependencies ++= Seq(Dependencies.Tapir.server, Dependencies.Tapir.http4sServer),
  )
  .dependsOn(core, cats % Test, testkit % Test)

lazy val http4s = project
  .in(file("integrations/http4s"))
  .settings(integrationSettings)
  .settings(
    name := "limits4s-http4s",
    libraryDependencies ++= Seq(Dependencies.Http4s.server, Dependencies.Http4s.client),
  )
  .dependsOn(core, cats % Test, testkit % Test)

lazy val sttp = project
  .in(file("integrations/sttp"))
  .settings(integrationSettings)
  .settings(
    name := "limits4s-sttp",
    libraryDependencies ++= Seq(Dependencies.Sttp.core, Dependencies.Sttp.cats),
  )
  .dependsOn(core, cats % Test, testkit % Test)

lazy val metrics4s = project
  .in(file("integrations/metrics4s"))
  .settings(integrationSettings)
  .settings(
    name := "limits4s-metrics4s",
    libraryDependencies ++= Seq(Dependencies.Metrics4s.core, Dependencies.Metrics4s.cats, Dependencies.Metrics4s.testkit),
  )
  .dependsOn(core, cats % Test, testkit % Test)

lazy val grafana = project
  .in(file("integrations/grafana"))
  .settings(commonSettings)
  .settings(
    name := "limits4s-metrics4s-grafana",
    libraryDependencies += Dependencies.Metrics4s.grafana,
  )
  .dependsOn(core, metrics4s)

lazy val examples = project
  .in(file("examples"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name := "limits4s-examples",
    libraryDependencies ++= Seq(
      Dependencies.Redis4Cats.effects,
      Dependencies.Cats.catsEffect3,
      Dependencies.Zio.redis,
      Dependencies.Tapir.circe,
      Dependencies.Tapir.http4sServer,
      Dependencies.Cats.catsEffect3Testing % Test,
    ),
  )
  .dependsOn(core, cats, zio, kyo, rapid, ox, lettuce, zioRedis, tapir, http4s, sttp, metrics4s, grafana, testkit)

lazy val it = project
  .in(file("it"))
  .settings(commonSettings)
  .settings(unpublished)
  .settings(
    name                      := "limits4s-it",
    scalaVersion              := Versions.scala3Next,
    sourceLevel               := "3.10",
    Test / fork               := true,
    Test / testForkedParallel := false,
    parallelExecution         := false,
    dockerHost,
    dependencyOverrides ++= sys.env.get("LIMITS4S_LETTUCE").map("io.lettuce" % "lettuce-core" % _).toSeq,
    libraryDependencies ++= Seq(
      Dependencies.IntegrationTesting.testcontainers,
      Dependencies.IntegrationTesting.scalatest,
      Dependencies.Redis4Cats.effects      % Test,
      Dependencies.Cats.catsEffect3        % Test,
      Dependencies.Cats.catsEffect3Testing % Test,
    ),
  )
  .dependsOn(core, cats, zio, kyo, rapid, ox, lettuce, zioRedis, testkit)

lazy val root = project
  .in(file("."))
  .settings(commonSettings)
  .settings(
    name                  := "limits4s",
    publish / skip        := true,
    mimaPreviousArtifacts := Set.empty,
    checkVulnerabilities  := Def.uncached {
      val artifacts = publishedDependencies.all(ScopeFilter(inAggregates(ThisProject))).value.flatten.distinct
      val found     = Vulnerabilities.of(artifacts)

      found.foreach { case (artifact, advisories) => streams.value.log.error(s"$artifact: ${advisories.mkString(", ")}") }
      if (found.nonEmpty) sys.error(s"${found.size} of ${artifacts.size} dependencies have known vulnerabilities")
      streams.value.log.info(s"${artifacts.size} dependencies, no known vulnerabilities")
    },
  )
  .aggregate(
    core,
    testkit,
    cats,
    zio,
    kyo,
    rapid,
    ox,
    lettuce,
    zioRedis,
    tapir,
    http4s,
    sttp,
    metrics4s,
    grafana,
    examples,
  )
