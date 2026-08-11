defmodule UdilyticsClientTest do
  @moduledoc """
  The public surface, and the promise attached to it.

  `track/3` returns `:ok`. It returns `:ok` when the client is switched off,
  when it is misconfigured, when the arguments are nonsense, and when the
  buffer process is not running. There is no input and no state of the world
  that makes it raise or block, because the host application's request handler
  is the thing on the other end of that promise.
  """
  use ExUnit.Case, async: false

  alias UdilyticsClient.Buffer

  setup do
    on_exit(fn ->
      Application.delete_env(:udilytics_client, :impl)
      Application.delete_env(:udilytics_client, :buffer)
      Application.delete_env(:udilytics_client, :enabled)
    end)
  end

  describe "no-op mode" do
    test "sends nothing when the client is switched off" do
      Application.put_env(:udilytics_client, :enabled, false)

      buffer = start_supervised!({Buffer, name: :off_buffer, flush_interval_ms: :timer.hours(1)})
      Application.put_env(:udilytics_client, :buffer, buffer)

      assert :ok = UdilyticsClient.track("order.placed")

      assert Buffer.stats(buffer).pending == 0
    end

    test "sends nothing when no endpoint or key is configured" do
      # `:enabled` defaults to true; the absence of configuration is what
      # switches it off here.
      refute UdilyticsClient.configured?()
      assert UdilyticsClient.impl() == UdilyticsClient.Noop
      assert :ok = UdilyticsClient.track("order.placed")
    end
  end

  describe "the behaviour" do
    test "an explicit impl takes precedence, even over the off switch" do
      Application.put_env(:udilytics_client, :enabled, false)
      Application.put_env(:udilytics_client, :impl, __MODULE__.Recorder)

      start_supervised!(__MODULE__.Recorder)

      assert :ok = UdilyticsClient.track("order.placed", 3, subject_id: "user-1")

      assert [{"order.placed", 3, [subject_id: "user-1"]}] = __MODULE__.Recorder.calls()
    end

    test "UdilyticsClient.Sender and UdilyticsClient.Noop both implement the behaviour" do
      for module <- [UdilyticsClient.Sender, UdilyticsClient.Noop] do
        assert UdilyticsClient.Behaviour in module.module_info(:attributes)[:behaviour]
      end
    end
  end

  describe "never raising" do
    setup do
      buffer =
        start_supervised!({Buffer, name: :facade_buffer, flush_interval_ms: :timer.hours(1)})

      Application.put_env(:udilytics_client, :buffer, buffer)
      Application.put_env(:udilytics_client, :impl, UdilyticsClient.Sender)

      {:ok, buffer: buffer}
    end

    test "a rejected event is counted, not raised", %{buffer: buffer} do
      assert :ok = UdilyticsClient.track("Not A Valid Name")

      assert Buffer.stats(buffer).dropped.invalid == 1
      assert Buffer.stats(buffer).pending == 0
    end

    test "arguments of the wrong type do not raise", %{buffer: buffer} do
      assert :ok = UdilyticsClient.track(:not_a_binary)
      assert :ok = UdilyticsClient.track("order.placed", %{not: "a number"})
      assert :ok = UdilyticsClient.track("order.placed", nil, "not a keyword list")
      assert :ok = UdilyticsClient.track("order.placed", nil, tags: "not a map")

      assert Buffer.stats(buffer).pending == 0
    end

    test "a dead buffer does not raise and does not block" do
      Application.put_env(:udilytics_client, :buffer, :no_such_buffer_is_running)

      assert :ok = UdilyticsClient.track("order.placed")
    end
  end

  defmodule Recorder do
    @moduledoc false
    @behaviour UdilyticsClient.Behaviour

    use Agent

    def start_link(_opts), do: Agent.start_link(fn -> [] end, name: __MODULE__)

    @impl true
    def track(name, value, opts) do
      Agent.update(__MODULE__, &[{name, value, opts} | &1])
      :ok
    end

    def calls, do: Agent.get(__MODULE__, &Enum.reverse/1)
  end
end
