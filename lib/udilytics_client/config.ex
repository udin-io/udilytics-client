defmodule UdilyticsClient.Config do
  @moduledoc """
  Everything the client reads from `config :udilytics_client, ...`.

  ## The off switch, and the three ways it is thrown

  `UdilyticsClient.track/3` must be safe to leave in a code path that runs in
  every environment, so there are three independent ways for it to become a
  no-op and none of them is an error:

    * `enabled: false` — the explicit switch, and what a host application's
      `config/test.exs` should set;
    * no `:endpoint` or no `:api_key` — *misconfiguration*, which the ticket
      requires be invisible to the host. It is logged once, loudly, at
      application start, and then nothing is sent. A library that crashed a
      boot sequence over a missing analytics key would be exactly the kind of
      dependency this one is trying not to be; and
    * `impl: SomeModule` — a host application's own test double, which takes
      precedence over both of the above so that a mock still receives calls in
      an environment where sending is switched off.

  ## Everything else

  | key | default | what it does |
  |---|---|---|
  | `:endpoint` | — | base URL, e.g. `"https://udilytics.udin.io"`. The `/v1/events` path is the client's business, not the caller's |
  | `:api_key` | — | the plaintext key, sent as `Authorization: Bearer` |
  | `:batch_size` | `100` | flush when this many events are waiting, and the most events in one request |
  | `:flush_interval_ms` | `5_000` | flush this often even when under `:batch_size` |
  | `:max_buffer_size` | `10_000` | past this, `track/3` drops and counts |
  | `:max_retries` | `3` | retries per delivery, then the batch is dropped |
  | `:retry_base_ms` | `500` | first backoff; doubles per attempt, with jitter |
  | `:max_retry_delay_ms` | `30_000` | ceiling on one backoff |
  | `:connect_timeout_ms` | `5_000` | per connection attempt; Finch's own default is 30s |
  | `:receive_timeout_ms` | `10_000` | per HTTP attempt |
  | `:shutdown_flush_ms` | `5_000` | how long `terminate/2` may spend on the tail |
  | `:req_options` | `[]` | merged into every `Req` request — this is where a host app puts `plug: {Req.Test, Stub}` |

  `:batch_size` has one hard constraint: the server refuses a request carrying
  more events than its own `max_batch` (1,000 by default) with a `413`, which
  this client treats as permanent and drops. Keep it comfortably under.
  """

  defstruct [
    :endpoint,
    :api_key,
    batch_size: 100,
    flush_interval_ms: :timer.seconds(5),
    max_buffer_size: 10_000,
    max_retries: 3,
    retry_base_ms: 500,
    max_retry_delay_ms: :timer.seconds(30),
    connect_timeout_ms: :timer.seconds(5),
    receive_timeout_ms: :timer.seconds(10),
    shutdown_flush_ms: :timer.seconds(5),
    req_options: []
  ]

  @type t :: %__MODULE__{}

  @app :udilytics_client

  @doc """
  Which module `UdilyticsClient.track/3` calls.

  See the moduledoc for the precedence: an explicit `:impl` first, then the
  enabled/configured checks, then the real sender.
  """
  @spec impl() :: module()
  def impl do
    case Application.fetch_env(@app, :impl) do
      {:ok, module} when is_atom(module) and not is_nil(module) -> module
      _unset -> if enabled?(), do: UdilyticsClient.Sender, else: UdilyticsClient.Noop
    end
  end

  @doc "Whether events are sent at all: switched on, and configured well enough to try."
  @spec enabled?() :: boolean()
  def enabled? do
    Application.get_env(@app, :enabled, true) and configured?()
  end

  @doc "Whether an endpoint and a key are both present."
  @spec configured?() :: boolean()
  def configured? do
    is_binary(Application.get_env(@app, :endpoint)) and
      is_binary(Application.get_env(@app, :api_key))
  end

  @doc "The registered name `UdilyticsClient.Sender` casts to."
  @spec buffer() :: GenServer.server()
  def buffer, do: Application.get_env(@app, :buffer, UdilyticsClient.Buffer)

  @doc """
  Builds the configuration a buffer runs with.

  Options passed to `UdilyticsClient.Buffer.start_link/1` win over application
  environment, so a test can start an isolated buffer pointed at its own stub
  without touching global state — which is what keeps those tests `async: true`.
  """
  @spec build(keyword()) :: t()
  def build(opts \\ []) do
    known = Map.keys(Map.from_struct(%__MODULE__{}))

    from_env =
      for {key, value} <- Application.get_all_env(@app), key in known, do: {key, value}

    from_opts = for {key, value} <- opts, key in known, do: {key, value}

    __MODULE__
    |> struct!(Keyword.merge(from_env, from_opts))
    |> cap_batch_size()
  end

  # `:batch_size` is the *flush threshold* as well as the request cap, so a
  # batch size larger than the buffer is a buffer that can never reach its own
  # threshold: it would fill, drop everything past `:max_buffer_size`, and
  # deliver only on the interval. Clamping is the quiet fix and the warning is
  # the loud one, because the configuration is still wrong.
  defp cap_batch_size(%__MODULE__{batch_size: batch, max_buffer_size: max} = config)
       when batch > max do
    require Logger

    Logger.warning(
      "udilytics_client :batch_size (#{batch}) is larger than :max_buffer_size (#{max}); " <>
        "using #{max}. A buffer that cannot reach its flush threshold only ever flushes on the interval."
    )

    %{config | batch_size: max}
  end

  defp cap_batch_size(config), do: config
end
