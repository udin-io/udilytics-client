defmodule UdilyticsClient.Sender do
  @moduledoc """
  The real `track/3`: build the event here, hand it to the buffer, return.

  Two things happen in the caller's process and neither of them can be moved.
  `UdilyticsClient.Event.new/3` stamps `occurred_at` and generates `event_id`
  — see that module for why both must be fixed at call time — and the result is
  cast, which is what makes this function return in microseconds regardless of
  what udilytics is doing.

  ## The rescue

  Everything is wrapped. This is the boundary between a host application and a
  library it should be able to ignore, and it is the one place in this codebase
  where "let it crash" is the wrong instinct: a bug in event construction must
  not take out the request that was merely trying to record something. The
  failure is logged and counted rather than swallowed silently, so it is
  findable.

  The rescue lives *here* rather than in `UdilyticsClient.track/3` on purpose.
  A rescue in the facade would also swallow the `Mox.UnexpectedCallError` a
  host application's mock raises, turning a failing test into a passing one.
  """
  @behaviour UdilyticsClient.Behaviour

  require Logger

  alias UdilyticsClient.Buffer
  alias UdilyticsClient.Config
  alias UdilyticsClient.Event

  @impl true
  def track(name, value, opts) do
    case Event.new(name, value, opts) do
      {:ok, event} ->
        Buffer.track(Config.buffer(), event)

      {:error, reason} ->
        reject(reason)
    end
  rescue
    exception ->
      reject({:exception, Exception.message(exception)})
  catch
    kind, value ->
      reject({kind, value})
  end

  defp reject(reason) do
    Logger.warning("#{inspect(__MODULE__)} refused an event: #{inspect(reason)}")

    # Cast rather than call, for the same reason `track/3` casts: a rejected
    # event must not be able to block the caller either.
    GenServer.cast(Config.buffer(), {:rejected, reason})

    :ok
  end
end
