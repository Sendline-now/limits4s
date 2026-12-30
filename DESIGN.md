# Design

## One request, one decision

A `Limit` describes a named policy. A `Check` binds it to a key and a positive cost. Names use 1–128 ASCII letters, digits, dots, underscores or hyphens. The prefix identifies the application's namespace. Each name and key pair may occur once per call. The `All` forms of the calls take a collection and decide it the same way. An empty collection is allowed without a store call, because no limit applies. Combine repeated charges into one cost so that two updates cannot overwrite each other.

The store makes the decision for the whole vector. It returns one `Store.Result` per check, in order. A positive `retryAfter` means that check blocked the request. When any check blocks, all balances and recovery times reflect the state before the attempted debit. An allowed `attempt` reports the balance after the debit. `peek` tests the same costs and reports the current balance and time to full recovery before any debit. The longest retry wins, with input order breaking ties. A refusal carries the state of that check, not only its limit, because one limit can be checked for several keys in a call.

For failure-only sign-in limits, charge before checking the password and reset on success. Peeking first and charging a wrong password afterwards would let every concurrent guess pass the preview, so the number of passwords checked would depend on concurrency and not on the limit.

## Arithmetic and time

Time is in integer milliseconds. A period must be a whole number of milliseconds, at least one. A remainder is rejected and not rounded, because a rounded period would change the rate without a word. The maximum time to refill a bucket or clear both sliding counters must fit in a Scala `FiniteDuration` value. The core uses exact integer products. Lua uses quotient and remainder pairs and falls back to binary multiplication for large products. This keeps integer intermediates exact even when the product would exceed the precision of a double.

An entry records the last accepted time and two numbers. A clock rollback freezes progress until that time and extends delays by the difference. We clamp injected times to the range from the Unix epoch through approximately 2^51 milliseconds and saturate exceptional rollback delays at the largest whole-millisecond duration.

The two numbers mean something only together with the algorithm, the period and, for a token bucket, the refill, so these are part of the counter's key. Kept in the value, they would make each version of a service treat the other's counter as empty during a rolling deploy, and every charge would clear the count. With a key for each, a caller gets at most both quotas. The quota is not part of the key, because the numbers count what was spent and not what is left. Versions with different quotas share one count, and the larger quota bounds the total. A count above a lowered quota leaves nothing available, and the wait is solved from the same equations.

## Token bucket

A token costs `per` units. Each elapsed millisecond pays off `refill` units of debt, down to zero. We round the outstanding debt up to whole tokens when reporting used capacity. A request waits for exactly the excess debt over capacity divided by the refill rate, rounded up to milliseconds. A successful request carries forward any fractional credit. Lua stores debt as whole milliseconds and a remainder modulo the refill rate.

## Sliding window

The sliding counter uses windows aligned to multiples of the period since the Unix epoch. We add the current count to the previous count weighted by the fraction of its window still overlapping, rounding the weighted term up. The available quota is therefore rounded down. The exact previous contribution could be anywhere from zero to the entire previous count. If that count is `p` and its estimate is `e`, the absolute error is at most `max(e, p - e)`, hence at most one quota. A burst near a boundary can realize most of this error.

When the current count leaves room for the requested cost, solve for when the previous contribution falls far enough. Otherwise wait for the boundary and solve the same inequality with the current count carried into the next window. Two counters suffice even for a large burst. A debit is fully forgotten at the second boundary.

## Fixed window

The fixed counter uses the same epoch alignment. A counter is forgotten at the next boundary. A client can spend nearly twice the nominal quota in a short interval across a boundary. 

## Window from the first hit

The counter with an expiry that services write by hand, `INCR` followed by `EXPIRE`, opens its window at the first hit. We keep the time the window opened and the count. The window is over once the period has passed, and the next accepted charge opens another one. A refused attempt writes nothing, so it cannot open or extend a window. The burst across two windows is the same as with the fixed window.

## In-memory ownership

One monitor encloses the clock read, expiry, decision and update. Two limiters share state when they share the store and prefix. Each live key belongs to one expiry group. A fixed-depth index uses six bits per level to find the earliest group. Updating or removing a key also removes its old deadline. Expiry visits only due groups, once per expired entry, for amortized constant work per check. The next operation reclaims idle entries. There is no background thread.

Memory is proportional to distinct live keys. A burst of fresh keys during a long period still consumes memory. A hard cap that discarded active debits would allow callers to evade the limit. Choose a bounded key space or the shared store for that workload.

## Stores and clients

A `Store` owns the counter transaction. The in-memory store and `ScriptStore` share that contract. A `ScriptClient` only transports commands for the latter. It sends the supplied strings as UTF-8 and accepts a flat list of integers. Only a missing script yields `None`. The core computes the lowercase SHA-1 digest of the script's UTF-8 bytes. Clients must treat the script, argument order and reply layout as internal details that can change in any release.

## Valkey and Redis

The application retains its connection. Lettuce accepts UTF-8 string commands directly or through `redis4cats`. The ZIO client uses explicit string inputs for both evaluation and a one-line deletion script. This keeps reset independent of the application's `CodecSupplier`. Keys have the form `<prefix>:<name>:<kind and period>:<key>`. `KeyEncoding.Sha256` substitutes a lowercase hex SHA-256 digest of the caller's key. It hides plain addresses in the store. Predictable values can still be guessed. The caller sees its original key in the decision.

One `EVALSHA` reads all keys before writing. A cache miss permits one `EVAL`, since the missing script has made no changes. Other errors are final. The default clock is server `TIME`. Both target servers replicate the resulting writes. Successful writes expire after the full recovery interval. For an injected clock, real expiry has a one-day minimum so that a paused test clock can exercise millisecond boundaries. Use server time in production.

The value holds the time and two numbers. A string of any other shape counts as an empty state. The alternative, an error, would switch the limit off or lock the caller out until somebody deleted the key, and it would do the same to every key during a rolling deploy to a release with another layout. The value is only replaced by a successful charge.

Each client applies a 250 ms default timeout per command. A cache miss can therefore use two timeouts. Lettuce uses `orTimeout` on each future and the ZIO client uses `timeoutFail`. A timeout can leave the outcome of a write unknown. Replaying a write that timed out could count a request twice. A client may have its own reconnect and replay policy, which remains under the application's control.

## Late commands

A frozen server runs the commands it had received when it resumes. Their callers have been told `StoreUnavailable` by then, and with `Refuse` a caller who was never let in would find the quota spent. So each call carries a deadline and the script makes no change after it.

The deadline has to be in the server's time, since the script can read no other clock. Every reply starts with the server's time, and the store keeps the difference between it and the monotonic time at which that call was sent. The difference is too large by the time the request traveled, so a deadline computed from it is late by at most one trip and never early. A call that the client still waits for is not refused by mistake unless the server's clock moved. A reply of the time alone means that the script found the call late. If it arrives before the timeout, the clock has moved, and the store sends the call once more with the difference taken from that very reply. The refused call changed nothing, so this is not a replay of a write.

The first call has no difference to work with and carries no deadline. An injected clock switches the deadline off.

## Store failures

The default is `OnStoreFailure.Allow` so a limiter outage does not take down the service. Choose `Refuse` for sensitive operations. One such check closes the entire request. All checks remain visible with unknown balances and recovery times. A closed decision uses `LimiterConfig.failureRetryAfter`, which defaults to one second, because the store cannot supply a recovery time. `reset` propagates the error so the caller can tell that clearing the limit was not confirmed.

A hung store would make every check of an outage wait for its timeout. The limiter therefore leaves the store alone after three timeouts in a row. Timeouts of overlapping calls are one sign and count once: under load a single stall catches many calls. A timeout therefore moves the count to a new round, and calls admitted in an older round no longer add to it. Only timeouts count: a quick error costs nothing, and it often concerns one key, which must not switch off the other limits. The first check of a pause tries the store at once, so a stall in the application itself costs one round trip and not a whole pause. Later tries are spaced by time alone, without marking one as in progress, so a canceled try cannot leave the limiter waiting for it. `reset` ignores the pause, because the caller asked for a change that no policy can stand in for.

## Waiting and cancellation

`await` attempts all checks together immediately and retries only an over-limit decision. It checks both elapsed monotonic time and the sum of requested sleeps against the budget. Each retry competes for capacity again. There is no first-come-first-served guarantee. Canceling a sleeping fiber abandons the wait. No permit is reserved for it.

## Runtime boundary

The core only asks for `Effect`, an alias of `bridge4s.AsyncEffect`. [bridge4s](https://github.com/Sendline-now/bridge4s) holds the instances and the tests of their behavior, and each runtime module here re-exports one of them. Invalid requests fail inside the effect. Limit and configuration construction validate their plain values immediately. Future failures expose the underlying cause. A canceled store call produces no decision. Callbacks, future creation and sleeps stay inside the runtime. One suite runs the limiter on every runtime.

## Header values

The legacy fields describe the blocking limit or the one with the fewest available units. The structured fields follow [draft-ietf-httpapi-ratelimit-headers-12](https://www.ietf.org/archive/id/draft-ietf-httpapi-ratelimit-headers-12.html), sections 2, 3 and 5 and appendix A.3.1. We advertise the policies and report one service limit. The selected policy wins any case-insensitive name collision. A bucket advertises its capacity and the time to refill from empty. A refusal uses the retry delay as its effective window. All delays round up to seconds. Unknown balances produce no quota fields. Every refusal carries `Retry-After`.

## HTTP placement

The Tapir request interceptor installs an endpoint interceptor. It selects checks after successful decoding and security so an unmatched endpoint cannot spend quota. For an account identity available only from security logic, apply the limit in server logic and declare optional header outputs. The http4s server wrapper chooses checks before the routes run. Returning an empty list bypasses either wrapper. The application controls identity and which peers can supply forwarding headers. The default refusal is a 429 for a spent quota and a 503 for a store that a closed limit could not reach.

The http4s client waits before acquiring the underlying response resource. A refused wait returns a local 429 so the request never reaches the upstream service. The response carries a `Limits4s-Refusal: local` header, which separates it from a 429 the upstream sent. Callers can use one limit per host or supply several checks. Hosts are compared in lower case without a final dot. Closing or canceling the wrapped resource preserves the underlying client's release action.

An `sttp` request determines the type of its response, so a local response cannot be built for every request. The `sttp` wrapper fails with an exception that carries the decision. It sits above the redirect handling that `sttp` backends include, so one request is counted once.

## Observation

Every event identifies an attempt, a peek or a reset. Waiting produces one attempt per try. A successful decision emits an event for each distinct policy name. A refusal identifies the blocking policy. Store failures also emit the affected names and the error. Duration covers one store operation, including a reset. Observer exceptions and failed effects are isolated from decisions. Events omit caller keys. Observers run inline and should return promptly.

## Metrics

The metrics adapter takes the limits at registration. Their names bound the label values, and the operation label separates peeks from charges. A limit that was not registered is counted under the single value `unregistered`, so the label stays bounded and a forgotten registration stays visible. The duration histogram records one observation per store operation even when several limits shared it. Keys and exception text are never labels. A reset yields no decision, so the decision counter has no series for it. The definitions are public so that dashboards and tables can be built from them. The `Grafana` module does that and does not depend on the names of the limits.

## Limitations

In-memory limits apply to one process. The shared store targets standalone servers, replication and Sentinel through the supplied client. On a cluster, all keys in a call must share one slot. A common hash tag in the prefix is one way to achieve this. Splitting the call by slot would lose atomicity.
