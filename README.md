# udilytics_client

The Elixir client for [udilytics](https://github.com/udin-io/udilytics). Add it,
configure a key, call `UdilyticsClient.track/3`.

```elixir
UdilyticsClient.track("order.placed", 99.90, subject_id: user.id, tags: %{plan: "pro"})
```

It returns `:ok`. It always returns `:ok`. It does not block on the network, it
does not raise on bad input, and it does not crash when udilytics is down, slow
or not configured at all — because a library that can make a checkout page
slower is a library teams stop calling, and an analytics pipeline nobody calls
has no data in it.

---

## Why it is not called `Udilytics`

The udilytics *server* is the OTP application `:udilytics`, and it already
defines a `Udilytics` module. udilytics monitors itself, which makes this
package a dependency of that one — so a client named `Udilytics` inside an
application named `:udilytics` could never be compiled into the same release as
the server it reports to.

So: OTP application `:udilytics_client`, every module under `UdilyticsClient.*`.
Nothing here can collide with anything the server defines, in either direction,
now or later.

## Where the contract lives

The wire format this client speaks, and the resource that validates it, live in
the [server repository](https://github.com/udin-io/udilytics). This package
duplicates two of the server's rules on purpose — the event name format and the
shape of `tags`, both in `UdilyticsClient.Event` — because the ingestion
endpoint is all-or-nothing per request, so one bad event would otherwise take
out every event batched with it.

That duplication can drift. The server pins this package by tag and runs its
contract tests against it, so a version bump is where drift is caught;
`UdilyticsClient.Delivery`'s `422` handling is the runtime backstop for when it
is not.

## Installation

```elixir
# mix.exs
{:udilytics_client, github: "udin-io/udilytics-client", tag: "v0.1.0"}
```

```elixir
# config/runtime.exs
config :udilytics_client,
  endpoint: "https://udilytics.udin.io",
  api_key: System.fetch_env!("UDILYTICS_API_KEY")
```

```elixir
# config/test.exs
config :udilytics_client, enabled: false
```

There is nothing to add to a supervision tree — the application starts its own.

## Usage

```elixir
UdilyticsClient.track("job.completed")
UdilyticsClient.track("job.completed", 1_240)

UdilyticsClient.track("order.placed", 99.90,
  subject_id: user.id,
  event_id: "order-#{order.id}",
  tags: %{plan: "pro", country: "gb"},
  properties: %{items: 3}
)
```

| argument | meaning |
|---|---|
| `name` | what happened. Lowercase, dot/underscore/dash separated, ≤ 120 characters — the server turns event names into TimescaleDB compression segments, so the shape is enforced rather than encouraged |
| `value` | the optional measure: an amount, a duration, a count |
| `:subject_id` | who or what the event concerns; the dimension unique counts are taken over |
| `:tags` | low-cardinality dimensions, at most 12, values must be strings, numbers or booleans. These are what charts group by |
| `:properties` | free-form payload. Never grouped by, deliberately unbounded |
| `:occurred_at` | a `DateTime` overriding "now", for backfills and after-the-fact recording |
| `:event_id` | your own idempotency key — see below |

### Idempotency

The server's identity is `(app_id, event_id, occurred_at)` and its ingest action
upserts on it, so the same event delivered twice is written once.

This client always generates an `event_id` and always stamps `occurred_at` **in
the calling process**, before the event is handed to anything else. That is what
makes *its* retries safe: a batch that times out and is re-posted carries the
same ids and lands as the same rows.

Supplying your own `:event_id`, derived from the thing that happened
(`"order-#{order.id}"`), extends the same guarantee to *your* retries — a job
that runs twice records the event once.

## Configuration

| key | default | what it does |
|---|---|---|
| `:endpoint` | — | base URL. The `/v1/events` path is the client's business |
| `:api_key` | — | plaintext key, sent as `Authorization: Bearer` |
| `:enabled` | `true` | the off switch |
| `:impl` | — | a module implementing `UdilyticsClient.Behaviour`; outranks `:enabled` |
| `:batch_size` | `100` | flush when this many events are waiting, and the most events in one request |
| `:flush_interval_ms` | `5_000` | flush this often even when under `:batch_size` |
| `:max_buffer_size` | `10_000` | past this, `track/3` drops and counts |
| `:max_retries` | `3` | retries per delivery, then the batch is dropped |
| `:retry_base_ms` | `500` | first backoff; doubles per attempt, with jitter |
| `:max_retry_delay_ms` | `30_000` | ceiling on one backoff |
| `:connect_timeout_ms` | `5_000` | per connection attempt; Finch's own default is 30s |
| `:receive_timeout_ms` | `10_000` | per HTTP attempt |
| `:shutdown_flush_ms` | `5_000` | how long `terminate/2` may spend on the tail |
| `:req_options` | `[]` | merged into every `Req` request — where `plug: {Req.Test, Stub}` goes |

Three of these have real constraints:

- **`:batch_size` must stay below the server's `max_batch`** (1,000 by default).
  A larger request is answered `413`, which this client treats as permanent and
  drops, loudly.
- **`:batch_size` is also the flush threshold**, so it is clamped to
  `:max_buffer_size` with a warning if it is set higher. A buffer that cannot
  reach its own threshold would fill, drop, and deliver only on the interval.
- **`:max_buffer_size` is how many events a node can lose if it dies.** The
  buffer is in memory; there is no durable queue in front of it. That is the
  trade for `track/3` costing microseconds, and it is why the buffer also
  flushes on shutdown.

Configuration is read when the application starts (for whether to run at all)
and on every call (for which module to dispatch to), so `config/runtime.exs` is
the right place for the endpoint and the key. Setting them *after* boot leaves
`track/3` dispatching to a sender whose buffer was never started.

Setting `:endpoint` or `:api_key` to nothing is *not* an error. The client logs
once at boot and then does nothing — misconfiguration must be invisible to the
host, and a library that can stop a deployment is a library teams remove.

## What happens to an event

1. `track/3` builds it — stamping `occurred_at` **now** and generating an
   `event_id` — and casts it to `UdilyticsClient.Buffer`. Microseconds, no
   network, no shared lock.
2. The buffer holds it until `:batch_size` events are waiting or
   `:flush_interval_ms` passes.
3. A task under `UdilyticsClient.TaskSupervisor` posts the batch to
   `POST /v1/events`, retrying transient failures with exponential backoff.
   Never `Task.start/1`: it gives the caller no failure signal, and delivery
   failing silently is what makes an analytics pipeline lie.
4. One delivery runs at a time. udilytics being slow is the case this library
   exists for, and a task per flush interval would turn a slow server into an
   unbounded pile of tasks each holding a batch.
5. On shutdown, `terminate/2` delivers what is left, within `:shutdown_flush_ms`.

## When things go wrong

Events are lost in exactly three situations, they are counted separately, and
none of them is silent:

| counter | means | fix |
|---|---|---|
| `dropped.overflow` | the host produced events faster than they could be delivered, and the buffer hit `:max_buffer_size` | raise the bound, lower the flush interval, or send fewer events |
| `dropped.invalid` | the server refused these events | read the log line — it carries the server's error codes |
| `dropped.delivery` | udilytics could not be reached, after retries | look at udilytics |

```elixir
UdilyticsClient.stats()
#=> %{pending: 12, delivered: 4_281, dropped: %{overflow: 0, invalid: 2, delivery: 0}}
```

For continuous measurement, attach to the telemetry instead — a counter you have
to remember to read is a counter nobody reads:

| event | measurements | metadata |
|---|---|---|
| `[:udilytics_client, :delivered]` | `%{count: n}` | `%{}` |
| `[:udilytics_client, :dropped]` | `%{count: n}` | `%{reason: :overflow \| :invalid \| :delivery, ...}` |

### The all-or-nothing endpoint

`POST /v1/events` accepts or refuses a whole batch: one invalid event and none
of them are written. It does say which — every error carries the zero-based
index of the event that caused it — so on a `422` this client drops the events
the server named and re-posts the rest, rather than losing a batch to one bad
member.

It also refuses the two mistakes that realistically cause a `422` up front, in
`UdilyticsClient.Event`: an event name the server's format would reject, and
tags that are not a bounded map of scalars. Those calls are refused and counted
rather than buffered.

## Testing in a host application

Two seams. Pick by what you are asserting.

**Asserting what you tracked** — mock the client itself:

```elixir
# test/support/mocks.ex
Mox.defmock(MyApp.AnalyticsMock, for: UdilyticsClient.Behaviour)

# config/test.exs
config :udilytics_client, impl: MyApp.AnalyticsMock

# the test
expect(MyApp.AnalyticsMock, :track, fn "order.placed", 99.90, _opts -> :ok end)
```

`:impl` outranks `:enabled`, so this keeps working in a suite where sending is
switched off.

**Asserting what you sent** — leave the client in place and stub the transport:

```elixir
# config/test.exs
config :udilytics_client,
  enabled: true,
  endpoint: "https://udilytics.test",
  api_key: "udi_test",
  req_options: [plug: {Req.Test, MyApp.Udilytics}]

# the test
Req.Test.stub(MyApp.Udilytics, fn conn -> Req.Test.json(conn, %{"accepted" => 1}) end)
UdilyticsClient.track("order.placed")
UdilyticsClient.flush()
```

Both keep `async: true` — which is exactly why the HTTP layer is `Req` plus
`Req.Test` rather than a behaviour and a mock. There is a behaviour here, and it
is for mocking *the client*, not the socket underneath it.

## Developing this package

```
mix deps.get
mix test
mix format
mix deps.audit
```

There is no database and no server involved — the suite stubs the transport with
`Req.Test`, which is why it is `async: true` throughout.

The end-to-end test — a real `UdilyticsClient.Buffer` posting over a real socket
to a real ingestion endpoint, with the rows read back out of the hypertable —
lives in the [server repository](https://github.com/udin-io/udilytics), at
`test/udilytics_web/client_ingestion_test.exs`, because that is where the server
is. Bumping the tag the server pins here is what runs it.
