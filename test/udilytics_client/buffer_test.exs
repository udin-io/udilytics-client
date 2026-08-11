defmodule UdilyticsClient.BufferTest do
  @moduledoc """
  The buffer's job is to be uninteresting to the host application.

  Everything here is a variation on one question: what happens to the process
  that called `track/3`? It must not wait, it must not be told about a failure
  it cannot act on, and it must not be able to make this process grow without
  limit. Delivery itself is stubbed — `UdilyticsClient.DeliveryTest` drives the
  real HTTP path, and the end-to-end test in the server project drives both at
  once.
  """
  use ExUnit.Case, async: true

  alias UdilyticsClient.Buffer
  alias UdilyticsClient.Event

  defp start_buffer(opts) do
    name = :"buffer_#{System.unique_integer([:positive])}"

    start_supervised!(
      {Buffer, Keyword.merge([name: name, flush_interval_ms: :timer.hours(1)], opts)},
      id: name
    )
  end

  # Reports every batch back to the test and succeeds.
  defp reporting_deliverer(test) do
    fn events, _config ->
      send(test, {:delivered, Enum.map(events, & &1.name)})
      {:ok, length(events), 0}
    end
  end

  defp track(buffer, name, opts \\ []) do
    {:ok, event} = Event.new(name, nil, opts)
    Buffer.track(buffer, event)
  end

  describe "batching" do
    test "flushes on the size threshold" do
      test = self()
      buffer = start_buffer(batch_size: 3, deliver: reporting_deliverer(test))

      track(buffer, "a.one")
      track(buffer, "a.two")
      refute_receive {:delivered, _}, 50

      track(buffer, "a.three")
      assert_receive {:delivered, ["a.one", "a.two", "a.three"]}, 500
    end

    test "delivers in the order events were tracked" do
      test = self()
      buffer = start_buffer(batch_size: 3, deliver: reporting_deliverer(test))

      for name <- ~w(a.one a.two a.three), do: track(buffer, name)

      assert_receive {:delivered, ["a.one", "a.two", "a.three"]}, 500
    end

    test "flushes on the interval threshold" do
      test = self()

      buffer =
        start_buffer(batch_size: 1_000, flush_interval_ms: 20, deliver: reporting_deliverer(test))

      track(buffer, "a.one")

      assert_receive {:delivered, ["a.one"]}, 500
    end

    test "never posts more than batch_size events in one request" do
      test = self()

      buffer =
        start_buffer(
          batch_size: 2,
          deliver: fn events, _config ->
            send(test, {:batch, length(events)})
            {:ok, length(events), 0}
          end
        )

      for i <- 1..6, do: track(buffer, "a.e#{i}")

      assert_receive {:batch, 2}, 500
      assert_receive {:batch, 2}, 500
      assert_receive {:batch, 2}, 500
      refute_receive {:batch, _}, 50
    end

    test "flushes what it holds on terminate" do
      test = self()
      buffer = start_buffer(batch_size: 1_000, deliver: reporting_deliverer(test))

      track(buffer, "a.tail")
      refute_receive {:delivered, _}, 50

      :ok = GenServer.stop(buffer)

      assert_receive {:delivered, ["a.tail"]}, 500
    end

    test "flush/2 delivers everything synchronously" do
      test = self()
      buffer = start_buffer(batch_size: 1_000, deliver: reporting_deliverer(test))

      track(buffer, "a.one")
      assert :ok = Buffer.flush(buffer)

      assert_received {:delivered, ["a.one"]}
      assert Buffer.stats(buffer).pending == 0
    end
  end

  describe "the bound" do
    # Deliveries that take a while, so events pile up behind one. `stats/1` is
    # still answered while this runs, which is itself the point: the buffer is
    # not the thing waiting on the network.
    defp slow_deliverer(ms) do
      fn events, _config ->
        Process.sleep(ms)
        {:ok, length(events), 0}
      end
    end

    test "drops rather than growing, and the drop is countable" do
      buffer = start_buffer(batch_size: 1, max_buffer_size: 3, deliver: slow_deliverer(300))

      # The first event starts a delivery that will not finish for 300ms, so
      # the next five queue behind it against a bound of three.
      for i <- 1..6, do: track(buffer, "a.e#{i}")

      stats = Buffer.stats(buffer)
      assert stats.pending == 3
      assert stats.dropped.overflow == 2
    end

    test "accepts again once the buffer drains" do
      buffer = start_buffer(batch_size: 1, max_buffer_size: 2, deliver: slow_deliverer(100))

      for i <- 1..4, do: track(buffer, "a.e#{i}")
      assert Buffer.stats(buffer).dropped.overflow == 1

      assert :ok = Buffer.flush(buffer)

      # Room again: the fifth event is accepted rather than dropped, and all
      # four that were accepted are delivered.
      track(buffer, "a.e5")
      assert Buffer.stats(buffer).dropped.overflow == 1
      assert eventually(fn -> Buffer.stats(buffer).delivered == 4 end)
    end

    test "a batch_size larger than the buffer is clamped, so the threshold stays reachable" do
      test = self()

      # Left unclamped this buffer could never reach its flush threshold: it
      # would fill at 2, drop everything after, and deliver only on the
      # interval — an hour away.
      buffer =
        start_buffer(batch_size: 500, max_buffer_size: 2, deliver: reporting_deliverer(test))

      track(buffer, "a.one")
      track(buffer, "a.two")

      assert_receive {:delivered, ["a.one", "a.two"]}, 500
      assert Buffer.stats(buffer).dropped.overflow == 0
    end

    test "track/2 returns immediately even while a delivery is in flight" do
      buffer =
        start_buffer(
          batch_size: 1,
          deliver: fn events, _config ->
            Process.sleep(300)
            {:ok, length(events), 0}
          end
        )

      track(buffer, "a.slow")

      # The buffer is now inside a 300ms delivery. A `track` that waited for it
      # would show up here as a request handler stalling on analytics.
      {elapsed, :ok} = :timer.tc(fn -> track(buffer, "a.fast") end, :millisecond)

      assert elapsed < 100
    end

    test "only one delivery is in flight at a time" do
      test = self()

      buffer =
        start_buffer(
          batch_size: 1,
          deliver: fn events, _config ->
            send(test, {:started, hd(events).name})
            Process.sleep(150)
            send(test, {:finished, hd(events).name})
            {:ok, length(events), 0}
          end
        )

      track(buffer, "a.one")
      track(buffer, "a.two")

      assert_receive {:started, "a.one"}, 500
      assert_receive {:finished, "a.one"}, 500
      assert_receive {:started, "a.two"}, 500
    end
  end

  describe "failure" do
    test "a persistently failing delivery drops events and keeps the buffer alive" do
      buffer =
        start_buffer(batch_size: 2, deliver: fn _events, _config -> {:error, :boom, 0} end)

      for i <- 1..4, do: track(buffer, "a.e#{i}")

      # Two batches of two, both refused.
      assert eventually(fn -> Buffer.stats(buffer).dropped.delivery == 4 end)
      assert Process.alive?(buffer)
      assert Buffer.stats(buffer).pending == 0
    end

    test "a delivery that raises is contained and counted" do
      buffer =
        start_buffer(batch_size: 2, deliver: fn _events, _config -> raise "boom" end)

      track(buffer, "a.one")
      track(buffer, "a.two")

      assert eventually(fn -> Buffer.stats(buffer).dropped.delivery == 2 end)
      assert Process.alive?(buffer)
    end

    test "a delivery that exits is contained and counted" do
      buffer =
        start_buffer(batch_size: 2, deliver: fn _events, _config -> exit(:killed) end)

      track(buffer, "a.one")
      track(buffer, "a.two")

      assert eventually(fn -> Buffer.stats(buffer).dropped.delivery == 2 end)
      assert Process.alive?(buffer)
    end

    test "a missing task supervisor loses the batch, not the buffer" do
      buffer =
        start_buffer(
          batch_size: 2,
          task_supervisor: :no_such_task_supervisor,
          deliver: reporting_deliverer(self())
        )

      track(buffer, "a.one")
      track(buffer, "a.two")
      track(buffer, "a.three")

      assert eventually(fn -> Buffer.stats(buffer).dropped.delivery == 2 end)
      assert Process.alive?(buffer)
      # The event that was not part of the taken batch is still held.
      assert Buffer.stats(buffer).pending == 1
    end

    test "events the server rejected are counted apart from events we failed to deliver" do
      buffer =
        start_buffer(
          batch_size: 2,
          deliver: fn events, _config -> {:ok, length(events) - 1, 1} end
        )

      track(buffer, "a.one")
      track(buffer, "a.two")

      assert eventually(fn -> Buffer.stats(buffer).delivered == 1 end)
      assert Buffer.stats(buffer).dropped.invalid == 1
      assert Buffer.stats(buffer).dropped.delivery == 0
    end
  end

  describe "a host application whose udilytics is unreachable" do
    test "keeps working while every delivery fails" do
      buffer =
        start_buffer(
          batch_size: 5,
          flush_interval_ms: 10,
          max_buffer_size: 20,
          deliver: fn _events, _config -> {:error, %RuntimeError{message: "econnrefused"}, 0} end
        )

      # Stand in for a host application serving requests throughout.
      for i <- 1..200 do
        assert :ok = track(buffer, "a.request", event_id: "req-#{i}")
        assert 1 + 1 == 2
      end

      assert Process.alive?(buffer)
      assert Buffer.stats(buffer).pending <= 20
    end
  end

  defp eventually(fun, attempts \\ 100) do
    cond do
      fun.() -> true
      attempts == 0 -> false
      true -> Process.sleep(10) && eventually(fun, attempts - 1)
    end
  end
end
