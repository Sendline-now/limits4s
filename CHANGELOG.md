# Changelog

[Back to the README](README.md)

## 0.1.0

- Check token buckets, sliding counters and fixed windows together. Preview balances, charge a cost, reset a key or wait for capacity.
- Keep counters in memory or share them through Valkey and Redis using Lettuce, `redis4cats` connections or `zio-redis`.
- Choose the store failure policy for each limit. Observe decisions, failures and durations by operation.
- Use `cats-effect`, `ZIO`, `Kyo` or `rapid`. Add HTTP handling with `Tapir` and `http4s` or export metrics through `metrics4s`.
- Test with manual time, a controllable failing store and a reusable store contract.
