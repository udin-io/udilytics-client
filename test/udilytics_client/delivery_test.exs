defmodule UdilyticsClient.DeliveryTest do
  @moduledoc """
  The wire contract, and what each way of failing means.

  Every response the ingestion endpoint can produce falls into one of three
  buckets, and getting an answer into the wrong bucket is how a client either
  hammers a server that will never accept its batch, or gives up on one that
  would have accepted it a second later:

    * **transient** — retry with backoff (`408/429/500/502/503/504`, and any
      transport error);
    * **the server refused these events** — never retry, and if it named which
      ones, re-post the rest;
    * **permanent** — never retry, drop, and say so loudly.

  Stubbed with `Req.Test` rather than a mocked HTTP behaviour, which is what
  keeps this file `async: true` and is exactly what a host application should
  do. The genuinely end-to-end test lives in the server project, in
  `test/udilytics_web/client_ingestion_test.exs`.
  """
  use ExUnit.Case, async: true

  alias UdilyticsClient.Config
  alias UdilyticsClient.Delivery
  alias UdilyticsClient.Event

  setup context do
    stub = :"stub_#{System.unique_integer([:positive])}"

    config = %Config{
      endpoint: "https://udilytics.test",
      api_key: "udi_secret",
      retry_base_ms: Map.get(context, :retry_base_ms, 1),
      max_retries: Map.get(context, :max_retries, 2),
      req_options: [plug: {Req.Test, stub}, retry_log_level: false]
    }

    {:ok, config: config, stub: stub}
  end

  defp events(names) do
    for name <- names do
      {:ok, event} = Event.new(name, nil, [])
      event
    end
  end

  defp accepted(conn, count) do
    conn
    |> Plug.Conn.put_status(202)
    |> Req.Test.json(%{"accepted" => count})
  end

  defp refused(conn, status, errors) do
    conn
    |> Plug.Conn.put_status(status)
    |> Req.Test.json(%{"errors" => errors})
  end

  describe "the request" do
    test "posts the batch to /v1/events with the key as a bearer token", %{
      config: config,
      stub: stub
    } do
      test = self()

      Req.Test.stub(stub, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)

        send(
          test,
          {:request, conn.method, conn.request_path, conn.req_headers, Jason.decode!(body)}
        )

        accepted(conn, 2)
      end)

      assert {:ok, 2, 0} = Delivery.deliver(events(~w(a.one a.two)), config)

      assert_received {:request, "POST", "/v1/events", headers, body}
      assert {"authorization", "Bearer udi_secret"} in headers
      assert %{"events" => [%{"name" => "a.one"}, %{"name" => "a.two"}]} = body
    end

    test "sends occurred_at and event_id for every event", %{config: config, stub: stub} do
      test = self()

      Req.Test.stub(stub, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(test, {:body, Jason.decode!(body)})
        accepted(conn, 1)
      end)

      assert {:ok, 1, 0} = Delivery.deliver(events(~w(a.one)), config)

      assert_received {:body, %{"events" => [event]}}
      assert {:ok, _datetime, 0} = DateTime.from_iso8601(event["occurred_at"])
      assert is_binary(event["event_id"])
    end
  end

  describe "transient failures" do
    test "retries a 500 and succeeds", %{config: config, stub: stub} do
      Req.Test.expect(stub, 1, &refused(&1, 500, [%{"code" => "internal_error"}]))
      Req.Test.expect(stub, 1, &accepted(&1, 1))

      assert {:ok, 1, 0} = Delivery.deliver(events(~w(a.one)), config)
    end

    test "retries a transport error and succeeds", %{config: config, stub: stub} do
      Req.Test.expect(stub, 1, &Req.Test.transport_error(&1, :econnrefused))
      Req.Test.expect(stub, 1, &accepted(&1, 1))

      assert {:ok, 1, 0} = Delivery.deliver(events(~w(a.one)), config)
    end

    test "retries a 429 and succeeds", %{config: config, stub: stub} do
      Req.Test.expect(stub, 1, fn conn ->
        conn
        |> Plug.Conn.put_resp_header("retry-after", "0")
        |> refused(429, [%{"code" => "overloaded"}])
      end)

      Req.Test.expect(stub, 1, &accepted(&1, 1))

      assert {:ok, 1, 0} = Delivery.deliver(events(~w(a.one)), config)
    end

    @tag retry_base_ms: 100
    test "backs off exponentially, then gives up", %{config: config, stub: stub} do
      Req.Test.stub(stub, &refused(&1, 503, [%{"code" => "unavailable"}]))

      {elapsed, result} =
        :timer.tc(fn -> Delivery.deliver(events(~w(a.one)), config) end, :millisecond)

      assert {:error, {:http_status, 503}, 0} = result

      # Two retries at a 100ms base: ~100ms then ~200ms, less up to 10% jitter.
      # Asserted as a floor rather than a window, so a slow machine cannot fail
      # it.
      assert elapsed >= 250
    end

    test "gives up after max_retries rather than retrying forever", %{config: config, stub: stub} do
      test = self()

      Req.Test.stub(stub, fn conn ->
        send(test, :attempt)
        refused(conn, 500, [%{"code" => "internal_error"}])
      end)

      assert {:error, {:http_status, 500}, 0} = Delivery.deliver(events(~w(a.one)), config)

      # One initial attempt plus `max_retries`, and no more.
      assert_received :attempt
      assert_received :attempt
      assert_received :attempt
      refute_received :attempt
    end
  end

  describe "permanent failures" do
    test "does not retry a 401", %{config: config, stub: stub} do
      test = self()

      Req.Test.stub(stub, fn conn ->
        send(test, :attempt)
        refused(conn, 401, [%{"code" => "unauthorized"}])
      end)

      assert {:error, {:http_status, 401}, 0} = Delivery.deliver(events(~w(a.one)), config)

      assert_received :attempt
      refute_received :attempt
    end

    test "does not retry a 413, and counts the batch as refused", %{config: config, stub: stub} do
      Req.Test.stub(stub, &refused(&1, 413, [%{"code" => "batch_too_large", "limit" => 1_000}]))

      assert {:error, {:http_status, 413}, 2} = Delivery.deliver(events(~w(a.one a.two)), config)
    end
  end

  describe "a 422, which the server answers all-or-nothing" do
    test "drops the events the server named and re-posts the rest", %{config: config, stub: stub} do
      test = self()

      Req.Test.expect(stub, 1, fn conn ->
        refused(conn, 422, [
          %{
            "code" => "invalid_event",
            "index" => 1,
            "reason" => "too_old",
            "field" => "occurred_at"
          }
        ])
      end)

      Req.Test.expect(stub, 1, fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        send(test, {:retried, Jason.decode!(body)})
        accepted(conn, 2)
      end)

      assert {:ok, 2, 1} = Delivery.deliver(events(~w(a.one a.two a.three)), config)

      assert_received {:retried, %{"events" => [%{"name" => "a.one"}, %{"name" => "a.three"}]}}
    end

    test "drops the whole batch when the server named nothing usable", %{
      config: config,
      stub: stub
    } do
      test = self()

      Req.Test.stub(stub, fn conn ->
        send(test, :attempt)
        refused(conn, 422, [%{"code" => "invalid_event", "reason" => "invalid"}])
      end)

      assert {:error, :rejected, 2} = Delivery.deliver(events(~w(a.one a.two)), config)

      assert_received :attempt
      refute_received :attempt
    end

    test "drops the whole batch when every event was named", %{config: config, stub: stub} do
      Req.Test.stub(stub, fn conn ->
        refused(conn, 422, [
          %{"code" => "invalid_event", "index" => 0},
          %{"code" => "invalid_event", "index" => 1}
        ])
      end)

      assert {:error, :rejected, 2} = Delivery.deliver(events(~w(a.one a.two)), config)
    end

    test "ignores an index the server could not possibly have meant", %{
      config: config,
      stub: stub
    } do
      Req.Test.stub(stub, fn conn ->
        refused(conn, 422, [%{"code" => "invalid_event", "index" => 99}])
      end)

      assert {:error, :rejected, 2} = Delivery.deliver(events(~w(a.one a.two)), config)
    end
  end

  describe "a payload that cannot be encoded" do
    test "is dropped as refused rather than crashing the delivery task", %{
      config: config,
      stub: stub
    } do
      Req.Test.stub(stub, fn _conn -> flunk("nothing should have been posted") end)

      # `UdilyticsClient.Event` refuses this at `track/3` time, so reaching
      # `Req` with it means the two rule sets have drifted. It must still not
      # be a crashed task.
      unsendable = %Event{
        name: "order.placed",
        occurred_at: DateTime.utc_now(),
        event_id: "e-1",
        properties: %{pid: self()}
      }

      assert {:error, {:unsendable, _exception}, 1} = Delivery.deliver([unsendable], config)
    end
  end

  describe "an empty batch" do
    test "is not a request", %{config: config, stub: stub} do
      Req.Test.stub(stub, fn _conn -> flunk("nothing should have been posted") end)

      assert {:ok, 0, 0} = Delivery.deliver([], config)
    end
  end
end
