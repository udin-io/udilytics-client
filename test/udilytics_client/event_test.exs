defmodule UdilyticsClient.EventTest do
  @moduledoc """
  The two properties the wire contract actually depends on.

  `occurred_at` is stamped where `track/3` was called, and every event carries
  a distinct `event_id`. Both are checked here rather than through the buffer,
  because both are decided in the *caller's* process and a test that goes
  through the buffer could not tell the difference between a value fixed at
  call time and one fixed at flush time.
  """
  use ExUnit.Case, async: true

  alias UdilyticsClient.Event

  describe "new/3" do
    test "stamps occurred_at at call time" do
      before = DateTime.utc_now()
      {:ok, event} = Event.new("order.placed", nil, [])
      later = DateTime.utc_now()

      assert DateTime.compare(event.occurred_at, before) in [:gt, :eq]
      assert DateTime.compare(event.occurred_at, later) in [:lt, :eq]
    end

    test "an explicit occurred_at wins" do
      instant = ~U[2026-01-01 00:00:00.000000Z]

      assert {:ok, %Event{occurred_at: ^instant}} =
               Event.new("order.placed", nil, occurred_at: instant)
    end

    test "generates a distinct event_id per event" do
      ids =
        for _ <- 1..500 do
          {:ok, event} = Event.new("order.placed", nil, [])
          event.event_id
        end

      assert length(Enum.uniq(ids)) == 500
    end

    test "an explicit event_id wins, so a caller can supply its own idempotency key" do
      assert {:ok, %Event{event_id: "order-17"}} =
               Event.new("order.placed", nil, event_id: "order-17")
    end

    test "carries value, subject_id, tags and properties" do
      {:ok, event} =
        Event.new("order.placed", 42,
          subject_id: "user-1",
          tags: %{country: "gb"},
          properties: %{note: "hi"}
        )

      assert event.value == 42
      assert event.subject_id == "user-1"
      assert event.tags == %{country: "gb"}
      assert event.properties == %{note: "hi"}
    end

    test "rejects a name the server's format would reject" do
      for name <- ["Order.Placed", "order placed", "order..placed", "", ".order", "order."] do
        assert {:error, {:invalid_name, ^name}} = Event.new(name, nil, [])
      end
    end

    test "rejects a non-binary name rather than raising" do
      assert {:error, {:invalid_name, :order_placed}} = Event.new(:order_placed, nil, [])
    end

    test "rejects a name longer than the server's limit" do
      name = String.duplicate("a", 121)
      assert {:error, {:invalid_name, ^name}} = Event.new(name, nil, [])
    end

    test "rejects a value that is not a number" do
      assert {:error, {:invalid_value, "12"}} = Event.new("order.placed", "12", [])
    end

    test "rejects tags that are not a map of scalars" do
      assert {:error, {:invalid_tags, _}} = Event.new("order.placed", nil, tags: [1, 2])
      assert {:error, {:invalid_tags, _}} = Event.new("order.placed", nil, tags: %{a: %{b: 1}})
    end

    test "rejects more tag keys than the server accepts" do
      tags = Map.new(1..13, &{"k#{&1}", 1})
      assert {:error, {:invalid_tags, ^tags}} = Event.new("order.placed", nil, tags: tags)
    end

    test "rejects unknown options rather than sending a field the server refuses" do
      assert {:error, {:unknown_options, [:app_id]}} =
               Event.new("order.placed", nil, app_id: "sneaky")
    end

    test "rejects properties JSON cannot carry, so one bad payload cannot lose a batch" do
      # Each of these raises inside `Jason.encode/1`, which at delivery time
      # would be a crashed task holding every event batched alongside it.
      for properties <- [
            %{user: %URI{}},
            %{at: ~U[2026-01-01 00:00:00Z]},
            %{pair: {1, 2}},
            %{pid: self()},
            %{fun: &String.upcase/1},
            %{nested: %{deeper: [%{worse: {:oops}}]}},
            %{bytes: <<0xFF, 0xFE>>}
          ] do
        assert {:error, {:invalid_properties, ^properties}} =
                 Event.new("order.placed", nil, properties: properties)
      end
    end

    test "accepts the properties JSON can carry" do
      properties = %{
        "a" => 1,
        b: "two",
        c: [1, "two", true, nil, %{d: 4}],
        e: %{f: %{g: [1.5]}},
        h: :an_atom
      }

      assert {:ok, %Event{properties: ^properties}} =
               Event.new("order.placed", nil, properties: properties)
    end

    test "refuses a payload nested past the traversal bound rather than walking it" do
      deep = Enum.reduce(1..12, "bottom", fn _i, acc -> %{next: acc} end)

      assert {:error, {:invalid_properties, _}} =
               Event.new("order.placed", nil, properties: deep)
    end
  end

  describe "to_wire/1" do
    test "sends only the fields the ingest action accepts" do
      {:ok, event} = Event.new("order.placed", 42, subject_id: "user-1", tags: %{country: "gb"})

      wire = Event.to_wire(event)

      assert Map.keys(wire) |> Enum.sort() ==
               ~w(event_id name occurred_at subject_id tags value)

      assert wire["name"] == "order.placed"
      assert wire["value"] == 42
    end

    test "omits nil fields, because the server requires tags and properties to be maps" do
      {:ok, event} = Event.new("order.placed", nil, [])

      wire = Event.to_wire(event)

      assert Map.keys(wire) |> Enum.sort() == ~w(event_id name occurred_at)
    end

    test "encodes occurred_at as ISO8601, which the server's timestamp type parses" do
      {:ok, event} = Event.new("order.placed", nil, occurred_at: ~U[2026-01-01 00:00:00.000000Z])

      assert Event.to_wire(event)["occurred_at"] == "2026-01-01T00:00:00.000000Z"
    end
  end
end
