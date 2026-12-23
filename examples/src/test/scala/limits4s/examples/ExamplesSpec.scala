package limits4s.examples

import java.nio.file.{Files, Path}

import scala.util.Using
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

import cats.effect.{IO, Ref}
import org.scalatest.wordspec.AsyncWordSpec
import org.scalatest.matchers.should.Matchers
import cats.effect.testing.scalatest.AsyncIOSpec
import org.http4s.{Header, Method, Request, Status, Uri}
import sttp.tapir.server.http4s.Http4sServerInterpreter
import org.typelevel.ci.CIString

import limits4s.Limiter
import limits4s.testkit.ManualClock

import limits4s.runtime.cats.CatsInstances.given

final class ExamplesSpec extends AsyncWordSpec, AsyncIOSpec, Matchers:
  "The guides" should {
    "use complete examples from the compiled sources for every Scala block that is not a build setting" in {
      IO.blocking {
        val cwd                                    = Path.of("").toAbsolutePath
        val root                                   = if cwd.endsWith("examples") then cwd.getParent else cwd
        def files(path: String, extension: String) = Using.resource(Files.list(root.resolve(path))) { entries =>
          entries.iterator.asScala.filter(_.toString.endsWith(extension)).toList
        }
        val sources                                = files("examples/src/main/scala/limits4s/examples", ".scala")
        val snippets                               = sources.map(p => Files.readString(p).replace("\r", "").stripPrefix("package limits4s.examples\n\n").trim)
        val docs                                   = root.resolve("README.md") :: files("docs", ".md")
        val blocks                                 = docs.flatMap { path =>
          val parts   = Files.readString(path).replace("\r", "").split("```", -1)
          withClue(path.toString) { parts.length % 2 shouldBe 1 }
          val checked = parts.indices.filter(_ % 2 == 1).map(parts).filter(_.startsWith("scala\n")).map(_.stripPrefix("scala\n").trim)
          checked.filterNot(_.startsWith("libraryDependencies")).map { body =>
            withClue(path.toString) { snippets should contain(body) }
            body
          }
        }
        blocks.distinct should contain theSameElementsAs snippets
      }
    }

    "clear earlier failures on success and refuse before another password check after ten failures" in {
      val limiter                      = Limiter.inMemory[IO](ManualClock())
      def signIn(matches: IO[Boolean]) = SignIn.verify(limiter, "reader@example.org", matches)
      for
        _        <- signIn(IO.pure(false))
        success  <- signIn(IO.pure(true))
        attempts <- signIn(IO.pure(false)).replicateA(10)
        blocked  <- signIn(IO.raiseError(new AssertionError("password was checked")))
        _        <- StoreTests.verify
      yield
        success shouldBe SignIn.Result.SignedIn
        attempts shouldBe List.fill(10)(SignIn.Result.InvalidPassword)
        blocked shouldBe a[SignIn.Result.Limited]
    }

    "check no more passwords than the limit allows when a hundred guesses arrive together" in {
      val limiter = Limiter.inMemory[IO](ManualClock())
      for
        checked <- Ref.of[IO, Int](0)
        guess    = checked.update(_ + 1) *> IO.sleep(50.millis).as(false)
        results <- IO.parReplicateAN(100)(100, SignIn.verify(limiter, "reader@example.org", guess))
        count   <- checked.get
      yield
        count shouldBe 10
        results.count(_ == SignIn.Result.InvalidPassword) shouldBe 10
    }

    "answer a refusal with the JSON body and the quota fields" in {
      val route                 = Http4sServerInterpreter[IO]().toRoutes(JsonRefusal.route(Limiter.inMemory[IO](ManualClock()), _ => IO.unit)).orNotFound
      def send(content: String) =
        route(Request[IO](Method.POST, Uri.unsafeFromString("/events")).withEntity(content).putHeaders(Header.Raw(CIString("X-Reader"), "reader")))
      for
        invalid <- send("")
        body    <- invalid.as[String]
        allowed <- send("opened").replicateA(119)
        refused <- send("opened")
        problem <- refused.as[String]
      yield
        invalid.status shouldBe Status.BadRequest
        body shouldBe """{"error":"invalid_event"}"""
        allowed.map(_.status).distinct shouldBe List(Status.NoContent)
        refused.status shouldBe Status.TooManyRequests
        problem shouldBe """{"error":"too_many_events"}"""
        refused.headers.get(CIString("Retry-After")).map(_.head.value) shouldBe Some("1")
        refused.headers.get(CIString("RateLimit-Limit")).map(_.head.value) shouldBe Some("120")
    }
  }
