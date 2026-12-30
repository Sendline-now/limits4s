# Compatibility

[Back to the README](README.md) · [Stores](docs/stores.md) · [Contributing](CONTRIBUTING.md)

## Scala and Java

The published modules use `Scala 3.9.0` and target Java 17 class files. The integration project compiles on
`Scala 3.10.1`. Building the complete tree requires JDK 25 and `sbt 2.1.4`.

| Modules | Lowest JVM tested for unit tests |
| --- | --- |
| Core, testkit, `cats-effect`, `ZIO`, `rapid`, both stores and the three integrations | 17 |
| `ox` | 21 |
| `Kyo` | 25 |

The server tests run on Java 25. The store module tests on Java 17 exercise configuration.

## Dependencies for 1.1.0

| Module | Version in this build |
| --- | --- |
| `limits4s-core` | `bridge4s-core` 1.0.1 |
| `limits4s-cats` | `cats-effect-kernel` 3.7.2 |
| `limits4s-zio` | `zio` 2.1.28 |
| `limits4s-kyo` | `kyo-core` 1.0.0-RC7 |
| `limits4s-rapid` | `rapid-core` 2.10.0 |
| `limits4s-ox` | `ox` 1.1.3 |
| `limits4s-lettuce` | `lettuce-core` 6.8.2.RELEASE with Netty 4.1.142.Final and Reactor 3.8.10, also tested on Lettuce 7.9.0.RELEASE |
| `limits4s-zio-redis` | `zio-redis` 1.3.3 |
| `limits4s-tapir` | `tapir-server` 1.14.5 |
| `limits4s-http4s` | `http4s-server` and `http4s-client` 0.23.39 |
| `limits4s-sttp` | `sttp` client 4.2.0 |
| `limits4s-metrics4s` | `metrics4s-core` 3.0.0 |
| `limits4s-metrics4s-grafana` | `metrics4s-grafana` 3.0.0 |

`bridge4s-core` has no dependencies of its own. Each runtime module also brings the `bridge4s` module of the same
name, 1.0.0. The testkit adds only the core.
The `redis4cats-effects` 2.0.6 recipe is tested with Lettuce 6.8.2.RELEASE only.
Do not upgrade its Lettuce dependency to 7.9.0.RELEASE for this recipe.
The server tests also passed with Netty 4.2.22.Final under Lettuce 6.8.2.RELEASE, in case another library brings it in.
CI does not repeat that combination.

## Servers

The store contract and server clock tests run on standalone Valkey 8.1.10, Redis 7.4.12 and Redis 8.2.3.
The images are `valkey/valkey:8.1.10-alpine`, `redis:7.4.12-alpine` and `redis:8.2.3-alpine`.
The tests cover both client adapters. Cluster and failover configurations are outside this matrix.
All keys in a single script must share a slot.

## Compatibility policy

Artifacts use `semver-spec`: a minor or a patch release keeps the public API, only a major one may change it.
From 1.0.1 on `MiMa` checks each release against the ones before it.
The `Kyo` adapter is excluded while its dependency is a release candidate.
`limits4s.Effect` is an alias of `bridge4s.AsyncEffect`, so a change there is a change of this API too.
Internal packages, script text, wire layouts and exception messages may change in any release.
A counter stored in a layout that the running version does not know starts again from empty, so during a rolling
deploy across such a change a limit can let through more than its quota. A change of the layout is announced in the
changelog. Changing the parameters of a limit is [safe](docs/limits-and-algorithms.md#change-a-limit).
The structured header style follows HTTP draft 12 and can change as the draft evolves.
