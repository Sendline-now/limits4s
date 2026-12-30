# Guides

[Back to the README](../README.md)

| Guide | Use it to |
| --- | --- |
| [Getting started](getting-started.md) | Count failed sign-ins and clear the counter on success. |
| [Limits and algorithms](limits-and-algorithms.md) | Select an algorithm, assign costs and combine checks. |
| [Stores](stores.md) | Choose a store, reuse a connection or implement a client. |
| [HTTP](http.md) | Select trusted keys and return quota headers or a JSON refusal from `Tapir` or `http4s`. |
| [Outgoing calls](outgoing-calls.md) | Wait for capacity before sending a request. |
| [Runtimes](runtimes.md) | Use Lettuce with `cats-effect`, `ZIO`, `Kyo`, `rapid` or `ox`. |
| [Observability](observability.md) | Separate previews from charges and track store failures. |
| [Testing](testing.md) | Move time, inject failures and run the store contract. |

See [design](../DESIGN.md) for arithmetic and atomicity, [compatibility](../COMPATIBILITY.md) for tested versions
and [examples](../examples/src/main/scala/limits4s/examples) for the sources.
