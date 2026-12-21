# Contributing

[Back to the README](README.md) · [Code of conduct](CODE_OF_CONDUCT.md) · [Security](SECURITY.md)

Include a small reproducer for a bug and a test that fails before the fix. For a public API change,
explain its effect on existing callers. Keep the design notes and compiled examples in sync.

## Build

Use JDK 25 and `sbt 2.1.3`. Docker is only needed for the integration suites. On Windows with Docker in WSL,
run the build from a Linux checkout in that distribution.

- Compile with `sbt "Test/compile; examples/compile; it/Test/compile"`.
- Format with `sbt "scalafmtAll; scalafmtSbt; it/scalafmtAll"`.
- Check formatting with `sbt "scalafmtCheckAll; scalafmtSbtCheck; it/scalafmtCheckAll"`.
- Check the next source level with `sbt 'set every sourceLevel := "future"; Test/compile'`.
- Run `sbt mimaReportBinaryIssues` and `sbt checkVulnerabilities`. The latter queries OSV for external dependencies.

## Tests

- `sbt "testOnly *"` runs the unit suites, including the check that each code block matches a compiled example.
- `sbt "it/testOnly *"` runs all server suites with Lettuce 6.8.2.RELEASE.
- `LIMITS4S_LETTUCE=7.9.0.RELEASE sbt "it/testOnly *Spec"` runs the same store binaries with Lettuce 7.
  `Redis4CatsSuite` is specific to the default version. Keep other integration suite names ending in `Spec`.
- Set `LIMITS4S_TEST_JAVA_HOME` to fork selected unit tests on another JVM. Keep the build on JDK 25.
  See [compatibility](COMPATIBILITY.md) for the runtime matrix.
- The build reads both variables when it loads. An sbt server that is already running keeps the values it started
  with, so run `sbt shutdown` before you change either of them.

Use `ManualClock` for time boundaries. A missing Docker service must fail its suite. Keep real servers in `it`.
The `examples` and `it` projects are unpublished.

## Layout

Keep the core independent of effect runtimes, HTTP servers and data clients.
Runtime instances live under `runtime/`, client adapters under `store/` and HTTP and metrics modules under
`integrations/`. The reusable store contract is in `testkit/`. Put design explanations in [DESIGN.md](DESIGN.md)
and user-facing examples in [examples](examples/src/main/scala/limits4s/examples).
