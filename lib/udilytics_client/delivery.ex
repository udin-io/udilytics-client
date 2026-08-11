defmodule UdilyticsClient.Delivery do
  @moduledoc """
  Posts one batch to `POST /v1/events` and decides what its answer meant.

  Runs inside a task under `UdilyticsClient.TaskSupervisor`, so everything here
  — including the sleeping that backoff does — happens away from the buffer and
  away from the caller.

  ## The three buckets

  Every possible answer is sorted into one of three, and the sorting is the
  entire content of this module:

  | answer | bucket | what happens |
  |---|---|---|
  | `202` | delivered | counted, done |
  | `408`, `429`, `500`, `502`, `503`, `504`, any transport error | transient | retried with exponential backoff, then dropped |
  | `422` | the server refused *these* events | the named events are dropped, the rest are re-posted |
  | anything else — `400`, `401`, `403`, `413` | permanent | dropped immediately |

  Retrying a permanent failure is how a client with a revoked API key turns
  into a denial of service against the server that revoked it. Not retrying a
  transient one is how a thirty-second deploy becomes an hour of missing data.

  ## Why retrying is safe at all

  A retried `POST` here is not a second write. The server's identity is
  `(app_id, event_id, occurred_at)` and its `:ingest` action upserts on it, so
  the same batch delivered twice writes the same rows and counts once — but
  only because `UdilyticsClient.Event` fixes both fields in the caller's
  process, before the first attempt. That is what lets this module use
  `retry: :transient` semantics on a non-idempotent HTTP method.

  ## The `422` path

  The endpoint is all-or-nothing per request: one invalid event and none of
  them are written. It does say *which* — each error carries the zero-based
  `index` of the event that caused it — so rather than dropping a whole batch
  for one bad member, the named events are removed and the remainder is posted
  again. Each pass strictly shrinks the batch, so the recursion is bounded by
  its length; a `422` that names nothing usable drops everything, because
  posting the identical batch again could only produce the identical answer.

  `UdilyticsClient.Event` already rejects the mistakes that realistically cause
  this. This is the backstop for when the client's copy of the server's rules
  falls behind, which it eventually will.
  """
  require Logger

  alias UdilyticsClient.Config
  alias UdilyticsClient.Event

  @path "/v1/events"
  @transient_statuses [408, 429, 500, 502, 503, 504]

  @typedoc """
  What one batch came to.

  `invalid` counts events the *server* refused, which is a different problem
  from a batch that never arrived, and `UdilyticsClient.Buffer` keeps the two
  counters apart for that reason.
  """
  @type result ::
          {:ok, delivered :: non_neg_integer(), invalid :: non_neg_integer()}
          | {:error, reason :: term(), invalid :: non_neg_integer()}

  @doc "Delivers a batch, retrying transient failures, and reports what became of it."
  @spec deliver([Event.t()], Config.t()) :: result()
  def deliver(events, config) do
    post(events, config, 0)
  rescue
    # Almost always a payload `Req` could not encode. `UdilyticsClient.Event`
    # refuses those at `track/3` time, so reaching here means its rules and
    # JSON's have drifted — in which case the batch can never be sent and
    # retrying it forever would be worse than losing it. Counted as refused
    # rather than undelivered, because nothing about the network went wrong.
    exception ->
      Logger.error(
        "#{inspect(__MODULE__)} could not send #{length(events)} events: " <>
          Exception.message(exception)
      )

      {:error, {:unsendable, exception}, length(events)}
  end

  defp post([], _config, invalid), do: {:ok, 0, invalid}

  defp post(events, config, invalid) do
    case Req.request(request(events, config)) do
      {:ok, %Req.Response{status: status}} when status in 200..299 ->
        {:ok, length(events), invalid}

      {:ok, %Req.Response{status: 422, body: body}} ->
        retry_without_rejected(events, config, invalid, body)

      {:ok, %Req.Response{status: status}} ->
        # Anything left here is either permanent, or transient and already
        # retried to exhaustion — the retry step does not return until it has
        # given up.
        {:error, {:http_status, status}, invalid + permanent_count(status, events)}

      {:error, exception} ->
        {:error, exception, invalid}
    end
  end

  # A `413` means the server will never accept this batch as posted — it is
  # over its `max_batch`. That is a misconfigured `:batch_size` rather than a
  # bad event, but from the batch's point of view it is just as refused, so it
  # is counted as refused rather than as a delivery failure that might have
  # gone otherwise.
  defp permanent_count(413, events) do
    Logger.error(
      "#{inspect(__MODULE__)} posted #{length(events)} events and the server refused the " <>
        "batch as too large. Lower :batch_size below the server's max_batch."
    )

    length(events)
  end

  defp permanent_count(_status, _events), do: 0

  defp request(events, config) do
    [
      method: :post,
      base_url: config.endpoint,
      url: @path,
      json: %{"events" => Enum.map(events, &Event.to_wire/1)},
      headers: [
        {"authorization", "Bearer " <> config.api_key},
        {"user-agent", user_agent()}
      ],
      receive_timeout: config.receive_timeout_ms,
      max_retries: config.max_retries,
      # A 2-arity function rather than `retry: :transient`, so the backoff is
      # ours to configure — `:retry_delay` may not be set alongside a function
      # returning `{:delay, ms}`, so the delay is computed here instead.
      retry: fn request, response_or_exception ->
        retry(request, response_or_exception, config)
      end
    ]
    |> Kernel.++(connect_options(config))
    |> Req.new()
    |> Req.merge(config.req_options)
  end

  # Bounds how long a *connect* may hang, which `:receive_timeout` does not
  # cover: Finch's default is 30 seconds, and a host whose DNS or firewall
  # blackholes udilytics would otherwise hold the one in-flight delivery slot
  # for that long on every attempt.
  #
  # Omitted when a host supplies its own `:finch` pool, because Req raises on
  # being given both.
  defp connect_options(config) do
    if Keyword.has_key?(config.req_options, :finch) do
      []
    else
      [connect_options: [timeout: config.connect_timeout_ms]]
    end
  end

  @doc """
  Whether to try again, and how long to wait first.

  Public because it is the rule this module is mostly *about*, and a rule
  buried in a closure is a rule nobody reads.
  """
  @spec retry(Req.Request.t(), Req.Response.t() | Exception.t(), Config.t()) ::
          {:delay, non_neg_integer()} | false
  def retry(request, response_or_exception, config) do
    if transient?(response_or_exception) do
      {:delay, delay(request, response_or_exception, config)}
    else
      false
    end
  end

  defp transient?(%Req.Response{status: status}), do: status in @transient_statuses
  # Every transport-level failure is transient: a refused connection, a DNS
  # answer that has not propagated, a pool that is momentarily empty. Req's own
  # `:transient` preset retries only three of those reasons by name, and the
  # ones it leaves out — `:nxdomain` above all — are exactly what a udilytics
  # that is being redeployed looks like from the outside.
  defp transient?(%Req.TransportError{}), do: true
  defp transient?(%Req.HTTPError{}), do: true
  defp transient?(_other), do: false

  defp delay(request, response_or_exception, config) do
    attempt = Req.Request.get_private(request, :req_retry_count, 0)

    # Exponential, with up to 10% of jitter subtracted so a fleet of hosts
    # coming back after an outage does not retry in lockstep.
    backoff =
      trunc(config.retry_base_ms * Integer.pow(2, attempt) * (1 - 0.1 * :rand.uniform()))

    # A server that said `retry-after` is telling us something we cannot work
    # out ourselves, so it is a floor rather than a replacement.
    backoff = max(backoff, retry_after(response_or_exception))

    min(backoff, config.max_retry_delay_ms)
  end

  defp retry_after(%Req.Response{} = response), do: Req.Response.get_retry_after(response) || 0
  defp retry_after(_exception), do: 0

  # -- the 422 path -----------------------------------------------------------

  defp retry_without_rejected(events, config, invalid, body) do
    case rejected_indexes(body, length(events)) do
      [] ->
        # The server refused the batch without naming a member of it. Posting
        # the same bytes again can only produce the same answer.
        Logger.warning(
          "#{inspect(__MODULE__)} dropping #{length(events)} events the server rejected: " <>
            inspect(body, limit: 20)
        )

        {:error, :rejected, invalid + length(events)}

      indexes ->
        keep =
          events
          |> Enum.with_index()
          |> Enum.reject(fn {_event, index} -> index in indexes end)
          |> Enum.map(&elem(&1, 0))

        Logger.warning(
          "#{inspect(__MODULE__)} dropping #{length(indexes)} events the server rejected, " <>
            "re-posting #{length(keep)}: #{inspect(body, limit: 20)}"
        )

        if keep == [] do
          {:error, :rejected, invalid + length(events)}
        else
          post(keep, config, invalid + length(indexes))
        end
    end
  end

  # Only indexes that could name an event in the batch we sent. An out-of-range
  # index is a server we do not understand, and trimming by it would drop the
  # wrong events.
  defp rejected_indexes(%{"errors" => errors}, size) when is_list(errors) do
    errors
    |> Enum.flat_map(fn
      %{"index" => index} when is_integer(index) and index >= 0 -> [index]
      _no_index -> []
    end)
    |> Enum.filter(&(&1 < size))
    |> Enum.uniq()
  end

  defp rejected_indexes(_body, _size), do: []

  defp user_agent do
    version = Application.spec(:udilytics_client, :vsn) || ~c"dev"
    "udilytics_client/#{version}"
  end
end
