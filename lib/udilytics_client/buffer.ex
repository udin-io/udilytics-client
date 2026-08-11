defmodule UdilyticsClient.Buffer do
  @moduledoc """
  Holds events for a moment and hands them to a delivery task.

  The shape is `Udilytics.Events.WriteBuffer`'s — flush on an interval *or* on
  a size threshold, flush again on `terminate/2` — which is in turn
  media_buyer's `attribution/event_status_buffer.ex`. Three things differ, and
  each one follows from this buffer living inside somebody else's application
  rather than inside the service.

  ## `track/2` is a cast, and the bound is checked here

  The server's buffer uses `GenServer.call` so a full buffer can be answered
  with a `429` the caller can act on. There is no such answer here: the caller
  is a request handler that has already decided to serve a page, and the only
  honest thing to tell it is nothing at all. So `track/2` casts and returns.

  A cast is only safe because this process never does slow work. Delivery runs
  in a task under `UdilyticsClient.TaskSupervisor`, so every callback here is a
  list prepend and an integer add, and a mailbox cannot accumulate behind a
  flush that is waiting on a socket. `:max_buffer_size` then bounds what is
  held: past it events are dropped and counted, because dropping telemetry is
  survivable and stalling the host is not.

  ## One delivery at a time

  A second delivery is not started while one is in flight. udilytics being slow
  is the case this whole module exists for, and the alternative — a task per
  flush interval — turns a slow server into an unbounded pile of tasks each
  holding a batch, which is the same unbounded growth the buffer was bounded to
  prevent. Events accumulate in the buffer instead, where there is a limit and
  a counter.

  Each delivery carries at most `:batch_size` events, because the server
  refuses a request with more events than its `max_batch` and answers `413`. A
  backlog therefore drains as a series of full batches rather than one
  oversized request that can never succeed.

  ## Failure is counted, never raised

  `Task.Supervisor.async_nolink/3`, not `Task.start/1`: `Task.start` gives the
  caller no failure signal at all, and delivery failing silently is precisely
  the outcome that makes an analytics pipeline lie. `async_nolink` reports both
  outcomes — `{ref, result}` when the task returns, `{:DOWN, ...}` when it
  crashes — and, being unlinked, a crash inside delivery cannot take this
  process (or the host's supervision tree) with it.

  Retries live in `UdilyticsClient.Delivery` and are bounded there. What comes
  back here is final: delivered, rejected by the server, or lost. All three are
  counted and readable through `stats/1`, and all three emit telemetry under
  `[:udilytics_client, ...]`.
  """
  # Longer than the supervisor default so `terminate/2` can finish a real
  # flush. `:shutdown_flush_ms` bounds what happens inside it, and this is that
  # bound plus room for the message round trip.
  use GenServer, shutdown: :timer.seconds(15)

  require Logger

  alias UdilyticsClient.Config
  alias UdilyticsClient.Delivery
  alias UdilyticsClient.Event

  @type stats :: %{
          pending: non_neg_integer(),
          delivered: non_neg_integer(),
          dropped: %{
            overflow: non_neg_integer(),
            invalid: non_neg_integer(),
            delivery: non_neg_integer()
          }
        }

  # -- client -----------------------------------------------------------------

  def start_link(opts) do
    {name, opts} = Keyword.pop(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  @doc """
  Offers one event. Never blocks, never raises, never reports failure.

  A cast to a name nothing is registered under is a no-op that returns `:ok`
  (`GenServer.cast/2` catches the `send`), so a client whose buffer is
  restarting loses the event rather than the caller.
  """
  @spec track(GenServer.server(), Event.t()) :: :ok
  def track(buffer \\ __MODULE__, %Event{} = event) do
    GenServer.cast(buffer, {:track, event})
  end

  @doc """
  Delivers everything currently held, and waits for it.

  For tests, and for a host application that wants the tail gone before it
  shuts something down. Ordinary code should never need it, and should not
  reach for it on a hot path: unlike an interval flush this one runs the
  deliveries *in this process*, so `track/3` casts queue in the mailbox for as
  long as it takes and the bound is not enforced until it returns.

  Returns `:ok` whether or not everything was delivered — anything that was not
  has already been counted by `stats/1` and announced on telemetry, and there
  is nothing a caller could do with a second copy of that news.
  """
  @spec flush(GenServer.server(), timeout()) :: :ok
  def flush(buffer \\ __MODULE__, timeout \\ :timer.seconds(30)) do
    # The budget the buffer spends is strictly smaller than the caller's
    # patience, so an unreachable udilytics ends this call by returning rather
    # than by exiting the caller with a timeout.
    GenServer.call(buffer, {:flush, budget(timeout)}, timeout)
  catch
    :exit, _reason -> :ok
  end

  defp budget(:infinity), do: :timer.hours(1)
  defp budget(timeout) when is_integer(timeout), do: max(timeout - 500, 0)

  @doc """
  What has happened so far: what is waiting, what landed, and what was lost.

  The three drop counters are deliberately separate. `:overflow` means the host
  produced events faster than they could be delivered, `:invalid` means the
  server refused them, and `:delivery` means udilytics could not be reached —
  three different problems with three different fixes, and one counter would
  hide which of them was happening.
  """
  @spec stats(GenServer.server()) :: stats()
  def stats(buffer \\ __MODULE__) do
    GenServer.call(buffer, :stats)
  catch
    :exit, _reason -> empty_stats()
  end

  defp empty_stats do
    %{pending: 0, delivered: 0, dropped: %{overflow: 0, invalid: 0, delivery: 0}}
  end

  # -- server -----------------------------------------------------------------

  @impl true
  def init(opts) do
    # Without this a supervisor's shutdown signal kills the process outright
    # and `terminate/2` never runs — which is the one moment the tail can be
    # saved rather than lost.
    Process.flag(:trap_exit, true)

    config = Config.build(opts)

    state = %{
      config: config,
      # Newest first; reversed on the way out so batches keep call order.
      buffer: [],
      count: 0,
      delivering: nil,
      delivered: 0,
      dropped: %{overflow: 0, invalid: 0, delivery: 0},
      deliver: Keyword.get(opts, :deliver, &Delivery.deliver/2),
      task_supervisor: Keyword.get(opts, :task_supervisor, UdilyticsClient.TaskSupervisor)
    }

    schedule_flush(state)
    {:ok, state}
  end

  @impl true
  def handle_cast({:track, event}, state) do
    if state.count >= state.config.max_buffer_size do
      telemetry(:dropped, %{count: 1}, %{reason: :overflow, pending: state.count})
      {:noreply, update_in(state.dropped.overflow, &(&1 + 1))}
    else
      state = %{state | buffer: [event | state.buffer], count: state.count + 1}

      if deliverable?(state) do
        {:noreply, state, {:continue, :deliver}}
      else
        {:noreply, state}
      end
    end
  end

  # Reported by `UdilyticsClient.Sender` when `track/3` was given something the
  # server would reject. Counted here so there is one place a host looks.
  def handle_cast({:rejected, reason}, state) do
    telemetry(:dropped, %{count: 1}, %{reason: :invalid, detail: reason})
    {:noreply, update_in(state.dropped.invalid, &(&1 + 1))}
  end

  @impl true
  def handle_call(:stats, _from, state) do
    {:reply, %{pending: state.count, delivered: state.delivered, dropped: state.dropped}, state}
  end

  def handle_call({:flush, budget_ms}, _from, state) do
    {:reply, :ok, drain(state, budget_ms)}
  end

  @impl true
  def handle_continue(:deliver, state) do
    {:noreply, start_delivery(state)}
  end

  @impl true
  def handle_info(:scheduled_flush, state) do
    state = if deliverable?(state, 1), do: start_delivery(state), else: state
    schedule_flush(state)
    {:noreply, state}
  end

  def handle_info({ref, result}, %{delivering: %{ref: ref}} = state) do
    Process.demonitor(ref, [:flush])
    state = record(%{state | delivering: nil}, result, state.delivering.count)

    if deliverable?(state), do: {:noreply, state, {:continue, :deliver}}, else: {:noreply, state}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, %{delivering: %{ref: ref}} = state) do
    state = record(%{state | delivering: nil}, {:error, reason, 0}, state.delivering.count)

    if deliverable?(state), do: {:noreply, state, {:continue, :deliver}}, else: {:noreply, state}
  end

  # Late replies from a delivery `terminate/2` already gave up on, and the exit
  # signals trapping brings. Neither is actionable.
  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(reason, state) do
    if state.count > 0 or state.delivering do
      Logger.debug(
        "#{inspect(__MODULE__)} flushing #{state.count} events on shutdown (#{inspect(reason)})"
      )
    end

    state = drain(state, state.config.shutdown_flush_ms)

    # Whatever the shutdown budget did not cover is gone, and is reported as
    # gone. A buffer that logs "keeping N events for retry" as the VM stops is
    # describing a retry that will never happen.
    if state.count > 0 do
      abandon(state.count, :shutdown)
    end

    :ok
  end

  # -- delivery ---------------------------------------------------------------

  defp deliverable?(state, threshold \\ nil)
  defp deliverable?(%{delivering: %{}}, _threshold), do: false

  defp deliverable?(state, threshold) do
    state.count >= (threshold || state.config.batch_size)
  end

  defp start_delivery(%{count: 0} = state), do: state

  defp start_delivery(state) do
    {batch, remaining} = take_batch(state)

    case spawn_delivery(remaining, batch) do
      {:ok, task} ->
        %{remaining | delivering: %{ref: task.ref, task: task, count: length(batch)}}

      {:error, reason} ->
        # The task supervisor is not running — it is restarting, or a host
        # started a buffer without one. Letting the exit through would take
        # this process down along with every event it is still holding, so the
        # batch that was already taken is counted as lost and the rest stays.
        record(remaining, {:error, {:no_task_supervisor, reason}, 0}, length(batch))
    end
  end

  defp spawn_delivery(state, batch) do
    {:ok,
     Task.Supervisor.async_nolink(state.task_supervisor, fn ->
       state.deliver.(batch, state.config)
     end)}
  catch
    :exit, reason -> {:error, reason}
  end

  # Oldest first, capped at one request's worth. The buffer holds newest-first,
  # so the split is done from the end.
  defp take_batch(state) do
    size = min(state.count, state.config.batch_size)
    keep = state.count - size

    {newest, oldest} = Enum.split(state.buffer, keep)

    {Enum.reverse(oldest), %{state | buffer: newest, count: keep}}
  end

  # Runs deliveries to completion, in this process's time rather than a task's,
  # within a wall-clock budget. Used by `flush/2` and by `terminate/2`; the
  # budget is why a host application's shutdown cannot be held open by a
  # udilytics that stopped answering.
  defp drain(state, budget_ms) do
    deadline = System.monotonic_time(:millisecond) + budget_ms

    state
    |> await_in_flight(deadline)
    |> drain_batches(deadline)
  end

  defp await_in_flight(%{delivering: nil} = state, _deadline), do: state

  defp await_in_flight(%{delivering: delivering} = state, deadline) do
    case Task.yield(delivering.task, remaining(deadline)) ||
           Task.shutdown(delivering.task, :brutal_kill) do
      {:ok, result} -> record(%{state | delivering: nil}, result, delivering.count)
      {:exit, reason} -> record(%{state | delivering: nil}, {:error, reason, 0}, delivering.count)
      _unfinished -> record(%{state | delivering: nil}, {:error, :timeout, 0}, delivering.count)
    end
  end

  defp drain_batches(%{count: 0} = state, _deadline), do: state

  defp drain_batches(state, deadline) do
    if remaining(deadline) <= 0 do
      state
    else
      # `take_batch/1` always removes at least one event, so this terminates
      # even when the deadline never bites.
      state
      |> start_delivery()
      |> await_in_flight(deadline)
      |> drain_batches(deadline)
    end
  end

  defp remaining(deadline), do: max(deadline - System.monotonic_time(:millisecond), 0)

  # -- accounting -------------------------------------------------------------

  defp record(state, {:ok, delivered, invalid}, batch_size) do
    # Every event in the batch is accounted for, including any a deliverer
    # forgot to mention. A counter that only adds up when the code is correct
    # is a counter that quietly hides the case it was there to catch.
    unaccounted = max(batch_size - delivered - invalid, 0)

    if delivered > 0, do: telemetry(:delivered, %{count: delivered}, %{})
    if invalid > 0, do: telemetry(:dropped, %{count: invalid}, %{reason: :invalid})
    if unaccounted > 0, do: abandon(unaccounted, :unaccounted)

    state
    |> Map.update!(:delivered, &(&1 + delivered))
    |> update_in([:dropped, :invalid], &(&1 + invalid))
    |> update_in([:dropped, :delivery], &(&1 + unaccounted))
  end

  defp record(state, {:error, reason, invalid}, batch_size) do
    lost = max(batch_size - invalid, 0)

    if invalid > 0, do: telemetry(:dropped, %{count: invalid}, %{reason: :invalid})
    if lost > 0, do: abandon(lost, reason)

    state
    |> update_in([:dropped, :invalid], &(&1 + invalid))
    |> update_in([:dropped, :delivery], &(&1 + lost))
  end

  # A deliverer that answered with something else is a bug in the deliverer,
  # and its batch is gone either way.
  defp record(state, other, batch_size) do
    record(state, {:error, {:unexpected_delivery_result, other}, 0}, batch_size)
  end

  # The one place events are lost for good, and it is deliberately loud. A
  # telemetry event so it can be alerted on, and a log line so it can be found
  # by somebody who was not already looking.
  defp abandon(count, reason) do
    Logger.warning(
      "#{inspect(__MODULE__)} dropped #{count} events after exhausting delivery: #{inspect(reason)}"
    )

    telemetry(:dropped, %{count: count}, %{reason: :delivery, detail: reason})
  end

  # -- plumbing ---------------------------------------------------------------

  defp schedule_flush(state) do
    Process.send_after(self(), :scheduled_flush, state.config.flush_interval_ms)
  end

  defp telemetry(event, measurements, metadata) do
    :telemetry.execute([:udilytics_client, event], measurements, metadata)
  end
end
