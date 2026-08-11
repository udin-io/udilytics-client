defmodule UdilyticsClient do
  @moduledoc """
  Record an event in udilytics. That is the whole library.

      UdilyticsClient.track("order.placed", 99.90, subject_id: user.id, tags: %{plan: "pro"})

  It returns `:ok`. It always returns `:ok`. It does not block on the network,
  it does not raise on bad input, and it does not crash when udilytics is down,
  slow, or not configured at all. A library that can make a checkout page
  slower is a library teams stop calling, so the whole design is arranged
  around being safe to ignore.

  ## Why this is not called `Udilytics`

  The udilytics *server* is the OTP application `:udilytics` and it already
  defines a `Udilytics` module. Ticket 07 has udilytics monitoring itself,
  which makes this package a dependency of that one — so a client named
  `Udilytics` in an app named `:udilytics` could never be compiled into the
  same release as the server it reports to. The ticket text's `Udilytics.track/3`
  was written before that consequence was noticed.

  So: OTP application `:udilytics_client`, every module under
  `UdilyticsClient.*`. Nothing here can collide with anything the server
  defines, in either direction, now or later.

  ## Installation

      # mix.exs
      {:udilytics_client, path: "../udilytics/client"}

      # config/runtime.exs
      config :udilytics_client,
        endpoint: "https://udilytics.udin.io",
        api_key: System.fetch_env!("UDILYTICS_API_KEY")

      # config/test.exs
      config :udilytics_client, enabled: false

  There is nothing to add to a supervision tree. See `UdilyticsClient.Config`
  for every option, and the package README for the longer version.

  ## What happens to an event

  1. `track/3` builds it — stamping `occurred_at` **now** and generating an
     `event_id` — and casts it to `UdilyticsClient.Buffer`.
  2. The buffer holds it until `:batch_size` events are waiting or
     `:flush_interval_ms` passes, whichever comes first.
  3. A task under `UdilyticsClient.TaskSupervisor` posts the batch to
     `POST /v1/events`, retrying transient failures with exponential backoff.
  4. On shutdown, `terminate/2` delivers whatever is left, within a budget.

  Events are lost in exactly three situations, and each is counted separately
  by `stats/0` and announced on `[:udilytics_client, :dropped]` telemetry:
  the buffer was full, the server rejected the event, or delivery failed for
  good. None of them is silent and none of them reaches the caller.

  ## Testing

  Host applications have two seams, and should pick by what they are asserting:

    * asserting *what was tracked* — mock `UdilyticsClient.Behaviour` with Mox
      and set `config :udilytics_client, impl: MyApp.AnalyticsMock`;
    * asserting *what was sent* — leave this client in place and stub the
      transport with `Req.Test`, via
      `config :udilytics_client, req_options: [plug: {Req.Test, MyApp.Udilytics}]`.

  Both keep `async: true`, which is why neither is a mocked HTTP behaviour.
  """

  alias UdilyticsClient.Buffer
  alias UdilyticsClient.Config

  @doc """
  Records that `name` happened.

  `name` must look like `"order.placed"` — lowercase, dot/underscore/dash
  separated, at most 120 characters. The server enforces that shape because
  event names become TimescaleDB compression segments, and it rejects a whole
  batch containing one bad name, so this client refuses the event up front and
  counts it instead.

  `value` is the optional measure — an amount, a duration, a count.

  ## Options

    * `:subject_id` — who or what the event concerns; the dimension unique
      counts are taken over
    * `:tags` — low-cardinality dimensions, at most 12, values must be strings,
      numbers or booleans. These are what charts group by
    * `:properties` — free-form payload, never grouped by, deliberately
      unbounded
    * `:occurred_at` — a `DateTime` overriding "now", for backfills and for
      events recorded after the fact
    * `:event_id` — your own idempotency key. Supply one derived from the thing
      that happened (an order id, say) and re-tracking it is free: the server's
      identity is `(app_id, event_id, occurred_at)` and it upserts. Leave it
      out and a UUID is generated, which still makes udilytics' own retries
      idempotent but cannot recognise *your* retry as one

  ## Examples

      UdilyticsClient.track("job.completed")
      UdilyticsClient.track("job.completed", 1_240)
      UdilyticsClient.track("order.placed", 99.90,
        subject_id: user.id,
        event_id: "order-\#{order.id}",
        tags: %{plan: "pro", country: "gb"},
        properties: %{items: 3}
      )

  """
  @spec track(String.t(), number() | nil, keyword()) :: :ok
  def track(name, value \\ nil, opts \\ []) do
    Config.impl().track(name, value, opts)
  end

  @doc """
  Delivers everything currently buffered and waits for it.

  Rarely needed — the buffer flushes on an interval and on shutdown. Useful
  before a deliberate `System.stop/0`, or in a test that wants the tail gone.
  """
  @spec flush(timeout()) :: :ok
  def flush(timeout \\ :timer.seconds(30)), do: Buffer.flush(Config.buffer(), timeout)

  @doc """
  Counters the host can read: what is waiting, what landed, and what was lost.

      %{
        pending: 12,
        delivered: 4_281,
        dropped: %{overflow: 0, invalid: 2, delivery: 0}
      }

  Returns zeros when the buffer is not running, which is also what "switched
  off" looks like. For continuous measurement attach to the
  `[:udilytics_client, :delivered]` and `[:udilytics_client, :dropped]`
  telemetry events instead — a counter you have to remember to read is a
  counter nobody reads.
  """
  @spec stats() :: Buffer.stats()
  def stats, do: Buffer.stats(Config.buffer())

  @doc "Which module `track/3` dispatches to. Public so a host can assert on its own wiring."
  @spec impl() :: module()
  defdelegate impl(), to: Config

  @doc "Whether an endpoint and an API key are both configured."
  @spec configured?() :: boolean()
  defdelegate configured?(), to: Config
end
