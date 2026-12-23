# Design

## One request, one decision

A `Limit` describes a named policy. A `Check` binds it to a key and a positive cost. Names use 1–128 ASCII letters, digits, dots, underscores or hyphens. The prefix identifies the application's namespace. Each name and key pair may occur once per call. The `All` forms of the calls take a collection and decide it the same way. An empty collection is allowed without a store call, because no limit applies. Combine repeated charges into one cost so that two updates cannot overwrite each other.

The store makes the decision for the whole vector. It returns one `Store.Result` per check, in order. A positive `retryAfter` means that check blocked the request. When any check blocks, all balances and recovery times reflect the state before the attempted debit. An allowed `attempt` reports the balance after the debit. `peek` tests the same costs and reports the current balance and time to full recovery before any debit. The longest retry wins, with input order breaking ties.

For failure-only sign-in limits, charge before checking the password and reset on success. Peeking first and charging a wrong password afterwards would let every concurrent guess pass the preview, so the number of passwords checked would depend on concurrency and not on the limit.

## Arithmetic and time

Time is in integer milliseconds. A positive sub-millisecond remainder in a period is truncated. A period must include at least one millisecond. The maximum time to refill a bucket or clear both sliding counters must fit in a Scala `FiniteDuration` value. The core uses exact integer products. Lua uses quotient and remainder pairs and falls back to binary multiplication for large products. This keeps integer intermediates exact even when the product would exceed the precision of a double.

An entry records the last accepted time and the algorithm parameters. A clock rollback freezes progress until that time and extends delays by the difference. We clamp injected times to the range from the Unix epoch through approximately 2^51 milliseconds and saturate exceptional rollback delays at the largest whole-millisecond duration. Changing the algorithm, quota, refill or whole-millisecond period starts a fresh counter on the next accepted write. Changing the failure policy leaves the counter alone.

## Token bucket

A token costs `per` units. Each elapsed millisecond pays off `refill` units of debt, down to zero. We round the outstanding debt up to whole tokens when reporting used capacity. A request waits for exactly the excess debt over capacity divided by the refill rate, rounded up to milliseconds. A successful request carries forward any fractional credit. Lua stores debt as whole milliseconds and a remainder modulo the refill rate.

## Sliding window

The sliding counter uses windows aligned to multiples of the period since the Unix epoch. We add the current count to the previous count weighted by the fraction of its window still overlapping, rounding the weighted term up. The available quota is therefore rounded down. The exact previous contribution could be anywhere from zero to the entire previous count. If that count is `p` and its estimate is `e`, the absolute error is at most `max(e, p - e)`, hence at most one quota. A burst near a boundary can realize most of this error.

When the current count leaves room for the requested cost, solve for when the previous contribution falls far enough. Otherwise wait for the boundary and solve the same inequality with the current count carried into the next window. Two counters suffice even for a large burst. A debit is fully forgotten at the second boundary.

## Fixed window

The fixed counter uses the same epoch alignment. A counter is forgotten at the next boundary. A client can spend nearly twice the nominal quota in a short interval across a boundary. A hand-written counter with an expiry starts its window at the first hit, so the two release a caller at different times.

## In-memory ownership

One monitor encloses the clock read, expiry, decision and update. Two limiters share state when they share the store and prefix. Each live key belongs to one expiry group. A fixed-depth index uses six bits per level to find the earliest group. Updating or removing a key also removes its old deadline. Expiry visits only due groups, once per expired entry, for amortized constant work per check. The next operation reclaims idle entries. There is no background thread.

Memory is proportional to distinct live keys. A burst of fresh keys during a long period still consumes memory. A hard cap that discarded active debits would allow callers to evade the limit. Choose a bounded key space or the shared store for that workload.

## Stores and clients

A `Store` owns the counter transaction. The in-memory store and `ScriptStore` share that contract. A `ScriptClient` only transports commands for the latter. It sends the supplied strings as UTF-8 and accepts a flat list of integers. Only a missing script yields `None`. The core computes the lowercase SHA-1 digest of the script's UTF-8 bytes. Clients must treat the script, argument order and reply layout as internal details that can change in any release.

## Valkey and Redis

The application retains its connection. Lettuce accepts UTF-8 string commands directly or through `redis4cats`. The ZIO client uses explicit string inputs for both evaluation and a one-line deletion script. This keeps reset independent of the application's `CodecSupplier`. Keys have the form `<prefix>:<name>:<key>`. `KeyEncoding.Sha256` substitutes a lowercase hex SHA-256 digest of the caller's key. It hides plain addresses in the store. Predictable values can still be guessed. The caller sees its original key in the decision.

One `EVALSHA` reads all keys before writing. A cache miss permits one `EVAL`, since the missing script has made no changes. Other errors are final. The default clock is server `TIME`. Both target servers replicate the resulting writes. Successful writes expire after the full recovery interval. For an injected clock, real expiry has a one-day minimum so that a paused test clock can exercise millisecond boundaries. Use server time in production.

Each client applies a 250 ms default timeout per command. A cache miss can therefore use two timeouts. Lettuce uses `orTimeout` on each future and the ZIO client uses `timeoutFail`. A timeout can leave the outcome of a write unknown. A frozen server applies the commands it had received when it resumes, so a check reported as `StoreUnavailable` can still be charged, at the time of the resumption. Replaying a write that timed out could count a request twice. A client may have its own reconnect and replay policy, which remains under the application's control.

## Store failures

The default is `OnStoreFailure.Allow` so a limiter outage does not take down the service. Choose `Refuse` for sensitive operations. One such check closes the entire request. All checks remain visible with unknown balances and recovery times. A closed decision uses `LimiterConfig.failureRetryAfter`, which defaults to one second, because the store cannot supply a recovery time. `reset` propagates the error so the caller can tell that clearing the limit was not confirmed.

## Waiting and cancellation

`await` attempts all checks together immediately and retries only an over-limit decision. It checks both elapsed monotonic time and the sum of requested sleeps against the budget. Each retry competes for capacity again. There is no first-come-first-served guarantee. Canceling a sleeping fiber abandons the wait. No permit is reserved for it.

## Runtime boundary

The core only asks for `Effect`. Invalid requests fail inside the effect. Limit and configuration construction validate their plain values immediately. Future failures expose the underlying cause. A canceled store call produces no decision. Callbacks, future creation and sleeps stay inside the runtime. Test-only adapters share one behavior suite. Kyo defers construction and catches exceptions in callbacks. Rapid completes a runtime promise from the future callback. No adapter needs a worker to block waiting for a future.

## Header values

The legacy fields describe the blocking limit or the one with the fewest available units. The structured fields follow [draft-ietf-httpapi-ratelimit-headers-12](https://www.ietf.org/archive/id/draft-ietf-httpapi-ratelimit-headers-12.html), sections 2, 3 and 5 and appendix A.3.1. We advertise the policies and report one service limit. The selected policy wins any case-insensitive name collision. A bucket advertises its capacity and the time to refill from empty. A refusal uses the retry delay as its effective window. All delays round up to seconds. Unknown balances produce no quota fields. Every refusal carries `Retry-After`.

## HTTP placement

The Tapir request interceptor installs an endpoint interceptor. It selects checks after successful decoding and security so an unmatched endpoint cannot spend quota. For an account identity available only from security logic, apply the limit in server logic and declare optional header outputs. The http4s server wrapper chooses checks before the routes run. Returning an empty list bypasses either wrapper. The application controls identity and which peers can supply forwarding headers.

The http4s client waits before acquiring the underlying response resource. A refused wait returns a local 429 so the request never reaches the upstream service. The response carries a `Limits4s-Refusal: local` header, which separates it from a 429 the upstream sent. Callers can use one limit per host or supply several checks. Closing or canceling the wrapped resource preserves the underlying client's release action.

## Observation

Every event identifies an attempt, a peek or a reset. Waiting produces one attempt per try. A successful decision emits an event for each distinct policy name. A refusal identifies the blocking policy. Store failures also emit the affected names and the error. Duration covers one store operation, including a reset. Observer exceptions and failed effects are isolated from decisions. Events omit caller keys. Observers run inline and should return promptly.

## Metrics

The metrics adapter takes the limits at registration. Their names bound the label values, and the operation label separates peeks from charges. A limit that was not registered is counted under the single value `unregistered`, so the label stays bounded and a forgotten registration stays visible. The duration histogram records one observation per store operation even when several limits shared it. Keys and exception text are never labels. A reset yields no decision, so the decision counter has no series for it.

## Limitations

In-memory limits apply to one process. The shared store targets standalone servers, replication and Sentinel through the supplied client. On a cluster, all keys in a call must share one slot. A common hash tag in the prefix is one way to achieve this. Splitting the call by slot would lose atomicity.
