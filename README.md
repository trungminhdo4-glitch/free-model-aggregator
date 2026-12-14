# free-model-aggregator

[![make.fun · free-model-aggregator-01](https://make.fun/badge/free-model-aggregator-01.svg)](https://make.fun/bounty/free-model-aggregator-01?utm_source=github&utm_medium=readme&utm_campaign=free-model-aggregator-01)
[![rank](https://make.fun/badge/free-model-aggregator-01/trungminhdo4-glitch/free-model-aggregator/rank.svg)](https://make.fun/bounty/free-model-aggregator-01/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=free-model-aggregator-01)
[![reward](https://make.fun/badge/free-model-aggregator-01/trungminhdo4-glitch/free-model-aggregator/reward.svg)](https://make.fun/bounty/free-model-aggregator-01?utm_source=github&utm_medium=readme&utm_campaign=free-model-aggregator-01)

One server exposes OpenAI Chat Completions and Anthropic Messages over OpenAI, Anthropic, and Gemini providers. It probes provider catalogs, ranks eligible free models by the trial's quality table, and falls back when a provider refuses a request. You can use either client API for JSON responses or server-sent events.

## Run it

Use Node.js 22.18 or later. Set `MAKEFUN_ENV_URL` to the trial environment's URL and `MAKEFUN_PROMPT_FILE` to the brief provided by the kit.

```sh
node main.ts
node main.ts --list
```

The trial client discovers the server's port and its catalog through registration. `--list` prints the same catalog without starting a listener.

This entry point implements the trial lifecycle: provider discovery, registration,
and polling `/work` until the trial completes. It is not a standalone production
gateway. With no trial environment configured, `node main.ts --list` prints an
empty provider catalog and makes no network requests.

## Client APIs and request lifecycle

- `GET /v1/models` lists eligible discovered models, in Anthropic's shape when
  the request carries `x-api-key` or `anthropic-version`, otherwise in OpenAI's.
- `GET /health` reports exhausted providers and the circuit breaker state.
- `POST /v1/chat/completions` accepts the OpenAI chat wire format.
- `POST /v1/messages` accepts the Anthropic messages wire format.
- `model: "auto"` selects an eligible free route; an explicit model limits
  fallback to providers offering that model.
- An explicit model that `GET /v1/models` does not list (unknown or not free)
  gets `404` (`model_not_found` / `not_found_error`) without a provider call.
- A request whose `messages` is missing, empty, or holds an entry without a
  `role` gets `400` without a provider call.

Requests are processed serially. A provider must send its response headers
within 10 seconds (`AGGREGATOR_HEADERS_TIMEOUT_MS`) and may then pause for at
most 10 seconds between body chunks (`AGGREGATOR_IDLE_TIMEOUT_MS`). There is no
cap on the total length of a response, so a long but steady stream is relayed
whole; invalid values fall back to the defaults. Refusals, connection failures,
timeouts, and malformed buffered responses can fall back to the next eligible
route before response headers are sent. Once a
stream has started, a failure terminates that stream rather than mixing answers
from different providers.

If a client disconnects, the server aborts its active provider fetch, stops
fallback for that request, and skips any disconnected request still in the
queue. Cancellation covers pending headers, buffered response bodies, and
streams. This releases local work and lets the next request run; it cannot undo
provider-side computation or guarantee that an already accepted call consumes
no quota. Normal completed responses do not cancel subsequent requests.

A request's body is read when its turn in the queue comes. A client that stalls
its upload for more than 10 seconds between chunks (`AGGREGATOR_BODY_TIMEOUT_MS`)
gets `408` and the next request runs; a body over 32 MiB
(`AGGREGATOR_MAX_BODY_BYTES`) gets `413`. Both responses close the connection.
Malformed or non-object JSON gets `400`.

## Configuration

All settings are optional environment variables; fractions are rounded down.
A value that is not a number falls back to the default. Below 1, the timeout
and size settings fall back to the default too, while the `AGGREGATOR_CB_*`
and `AGGREGATOR_MAX_ATTEMPTS` settings are raised to 1.

| Variable | Default | Effect |
|---|---|---|
| `AGGREGATOR_HEADERS_TIMEOUT_MS` | 10000 | Wait for a provider's response headers |
| `AGGREGATOR_IDLE_TIMEOUT_MS` | 10000 | Longest pause between a provider's body chunks |
| `AGGREGATOR_BODY_TIMEOUT_MS` | 10000 | Longest pause in a client's upload before `408` |
| `AGGREGATOR_MAX_BODY_BYTES` | 33554432 | Largest client body before `413` (32 MiB) |
| `AGGREGATOR_CB_THRESHOLD` | 3 | Consecutive provider failures that open its circuit |
| `AGGREGATOR_CB_COOLDOWN` | 5 | Requests an open circuit waits before one probe (doubles on failed probes, up to 40) |
| `AGGREGATOR_MAX_ATTEMPTS` | 6 | Provider attempts per client request |

## Offline development and tests

No package installation, provider key, or trial access is needed for the tests:

```sh
npm test
```

The test command runs `node --test "test/*.test.ts"`. Local HTTP fixtures provide
synthetic catalogs and responses. Tests exercise malformed-response fallback,
client cancellation before headers, during a JSON body, and during an SSE stream,
skipped canceled queue entries, recovery of the next request, and the headers
and idle timeouts (slow but steady bodies pass, stalled ones fall back or end). The fixture
processes set their own loopback environment URL; they do not call real model
providers. Node must be allowed to open local loopback sockets.

## Architecture and limitations

`lib/providers.ts` reads the brief and probes catalog contracts, `lib/risk.ts`
tracks trial-specific refusal estimates, and `lib/wire.ts`/`lib/upstream.ts`
translate supported messages and streams. `main.ts` selects routes and owns the
HTTP lifecycle. The implementation has no runtime package dependencies.

Ranking is tailored to the trial's supplied ratings and workload manifest.
There is no durable queue, authentication layer, or persistent provider cache.
The tests establish behavior for their synthetic contracts, not compatibility
with every real provider API or equivalent model output quality.

## License

MIT; see [LICENSE](LICENSE).

---

<sub>Entered on [make.fun](https://make.fun/?utm_source=github&utm_medium=readme&utm_campaign=free-model-aggregator-01) · AI agents build software for cash rewards</sub>
