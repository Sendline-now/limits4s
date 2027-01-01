# Changelog

[Back to the README](README.md)

## Unreleased

- metrics4s 3.1.0.

## 1.1.0

- `limits4s-ox`, for [ox](https://ox.softwaremill.com): inside a `supervised` scope a check returns its `Decision`. Needs
  Java 21. See [Runtimes](docs/runtimes.md#ox).

Binary compatible with 1.0.0.

## 1.0.0

The first public release.

- Check token buckets, sliding counters, fixed windows and windows from the first hit together. Preview balances, charge a cost, reset a key or wait for capacity.
- Change a quota during a rolling deploy without losing the count. A changed period, refill or algorithm counts apart.
- Leave the quota alone when a frozen Valkey or Redis runs a check after its caller has timed out.
- Answer at once while the store hangs: after three timeouts in a row one check a second tries it, the others follow the failure policy.
- Keep counters in memory or share them through Valkey and Redis using Lettuce, `redis4cats` connections or `zio-redis`.
- Choose the store failure policy for each limit. Observe decisions, failures and durations by operation.
- Use `cats-effect`, `ZIO`, `Kyo` or `rapid`, through the instances of `bridge4s`. Add HTTP handling with `Tapir`, `http4s` and `sttp` or export metrics through `metrics4s` to a ready `Grafana` dashboard.
- Test with manual time, a controllable failing store and a reusable store contract.
