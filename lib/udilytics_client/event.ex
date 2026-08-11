defmodule UdilyticsClient.Event do
  @moduledoc """
  One event, built in the caller's process and frozen there.

  ## Why anything at all happens in the caller

  Two fields have to be decided at `track/3` time rather than at flush time,
  and they are the reason this module exists instead of the buffer simply
  holding the arguments it was given.

  **`occurred_at`.** The buffer holds an event for up to a flush interval, and
  a delivery that fails and retries holds it for longer. A timestamp assigned
  when the batch is posted would move every event by the buffer delay, which
  is the difference between "orders spiked at 14:03" and "orders spiked at
  14:08". The server records its own `received_at` separately, so the gap
  between the two stays visible as evidence rather than being papered over.

  **`event_id`.** The server's identity is `(app_id, event_id, occurred_at)`
  and its `:ingest` action upserts on it, so a batch delivered twice writes the
  same rows twice and counts once — but only if the id is *stable across
  retries*. An id generated inside the delivery attempt is a different id on
  the second attempt, and the upsert then has nothing to match. Both halves
  are fixed here, once, before the event is ever handed to another process.

  Note that the server's `Udilytics.Events.Event` defaults both fields too. Its
  defaults are evaluated at action time, which is exactly the drift described
  above; its own `WriteBuffer` materialises them at submit time for the same
  reason this module does.

  ## Why the client validates at all

  The ingestion endpoint is **all-or-nothing per request**: if one event in a
  batch fails validation, none of them are written. So a single mistyped event
  name in a long-lived buffer does not lose one event, it loses every event
  that happens to be batched with it, on every retry, until the caller is
  fixed. Checking the two rules a caller realistically trips over — the event
  name's format, and the shape of `tags` — turns that into a single rejected
  call.

  This is a deliberate, bounded duplication of the server's rules, and it is
  bounded on purpose: everything else is left to the server, and
  `UdilyticsClient.Delivery` treats a `422` by dropping the events the server
  named and re-posting the rest. That is the backstop for the day these two
  lists disagree.

  ## Why `properties` is checked at all

  `properties` is documented as free-form and unbounded, and it is — but only
  within what JSON can carry. A caller passing an Ecto schema, a tuple or a pid
  produces a `Jason.EncodeError` *at delivery time*, inside a task, holding a
  batch: the bad event takes every event batched with it, and the failure
  surfaces as a delivery error a long way from the call that caused it. So the
  check happens here, where it costs one refused call and names the field.
  """

  @enforce_keys [:name, :occurred_at, :event_id]
  defstruct [:name, :occurred_at, :event_id, :value, :subject_id, :tags, :properties]

  @type t :: %__MODULE__{
          name: String.t(),
          occurred_at: DateTime.t(),
          event_id: String.t(),
          value: number() | nil,
          subject_id: String.t() | nil,
          tags: map() | nil,
          properties: map() | nil
        }

  @type error ::
          {:invalid_name, term()}
          | {:invalid_value, term()}
          | {:invalid_tags, term()}
          | {:invalid_properties, term()}
          | {:invalid_option, atom(), term()}
          | {:unknown_options, [atom()]}

  # Mirrors `Udilytics.Events.Event`'s `@name_format` and its `max_length`.
  # Event names become TimescaleDB compression segments, which is why the
  # server constrains them at all.
  @name_format ~r/^[a-z0-9]+([._-][a-z0-9]+)*$/
  @max_name_length 120

  # Mirrors `Udilytics.Events.Validations.BoundedTags`. Only the key count and
  # the "values must be scalar" rule are checked here — the two that reject a
  # whole batch for a structural mistake. Key and value *lengths* are left to
  # the server, because those are the rules most likely to be loosened, and a
  # stale copy of a limit is worse than no copy.
  @max_tag_keys 12

  # How deep a `properties` payload may nest before it is refused. Not a server
  # rule — a bound on the traversal below, so that checking a payload cannot
  # itself become the expensive thing on a hot path.
  @max_depth 10

  @options [:occurred_at, :event_id, :subject_id, :tags, :properties]

  @doc """
  Builds an event, or says why it cannot.

  Returns `{:error, reason}` rather than raising: the caller is a request
  handler that asked to record something, and refusing to record it is not
  grounds for failing whatever it was actually doing.
  """
  @spec new(term(), term(), keyword()) :: {:ok, t()} | {:error, error()}
  def new(name, value, opts) do
    with :ok <- check_options(opts),
         :ok <- check_name(name),
         :ok <- check_value(value),
         :ok <- check_map(:tags, opts[:tags], @max_tag_keys),
         :ok <- check_map(:properties, opts[:properties], :unbounded),
         :ok <- check_string(:subject_id, opts[:subject_id]),
         :ok <- check_string(:event_id, opts[:event_id]),
         :ok <- check_occurred_at(opts[:occurred_at]) do
      {:ok,
       %__MODULE__{
         name: name,
         value: value,
         # `DateTime.utc_now/0` here, in the caller, is the whole point of the
         # moduledoc above.
         occurred_at: opts[:occurred_at] || DateTime.utc_now(),
         event_id: opts[:event_id] || uuid4(),
         subject_id: opts[:subject_id],
         tags: opts[:tags],
         properties: opts[:properties]
       }}
    end
  end

  @doc """
  The JSON shape `POST /v1/events` accepts.

  String keys, and **only** the attributes `Udilytics.Events.Event`'s `:ingest`
  action accepts — an unknown field is a `NoSuchInput` error there, which
  rejects the whole batch. `nil`s are omitted rather than sent: `tags` and
  `properties` are `allow_nil? false` with defaults on the server, so an
  explicit `null` is a validation failure where an absent key is a default.
  """
  @spec to_wire(t()) :: map()
  def to_wire(%__MODULE__{} = event) do
    %{
      "name" => event.name,
      "occurred_at" => DateTime.to_iso8601(event.occurred_at),
      "event_id" => event.event_id,
      "value" => event.value,
      "subject_id" => event.subject_id,
      "tags" => event.tags,
      "properties" => event.properties
    }
    |> Map.reject(fn {_key, value} -> is_nil(value) end)
  end

  # -- checks -----------------------------------------------------------------

  defp check_options(opts) when is_list(opts) do
    if Keyword.keyword?(opts) do
      case Keyword.keys(opts) -- @options do
        [] -> :ok
        unknown -> {:error, {:unknown_options, Enum.uniq(unknown)}}
      end
    else
      {:error, {:invalid_option, :opts, opts}}
    end
  end

  defp check_options(opts), do: {:error, {:invalid_option, :opts, opts}}

  defp check_name(name) when is_binary(name) do
    if String.length(name) <= @max_name_length and Regex.match?(@name_format, name) do
      :ok
    else
      {:error, {:invalid_name, name}}
    end
  end

  defp check_name(name), do: {:error, {:invalid_name, name}}

  defp check_value(nil), do: :ok
  defp check_value(value) when is_number(value), do: :ok
  defp check_value(value), do: {:error, {:invalid_value, value}}

  defp check_map(_key, nil, _max_keys), do: :ok

  defp check_map(key, map, max_keys) when is_map(map) and not is_struct(map) do
    cond do
      max_keys != :unbounded and map_size(map) > max_keys ->
        {:error, {error_key(key), map}}

      key == :tags and not Enum.all?(map, fn {_k, v} -> scalar?(v) end) ->
        {:error, {:invalid_tags, map}}

      not encodable?(map, @max_depth) ->
        {:error, {error_key(key), map}}

      true ->
        :ok
    end
  end

  defp check_map(key, other, _max_keys), do: {:error, {error_key(key), other}}

  defp error_key(:tags), do: :invalid_tags
  defp error_key(:properties), do: :invalid_properties

  defp scalar?(value) when is_number(value) or is_boolean(value), do: true
  defp scalar?(value) when is_binary(value), do: String.valid?(value)
  defp scalar?(_value), do: false

  # What JSON can carry without the caller having to remember to write an
  # encoder for it. Structs are rejected on purpose, `DateTime` included: a
  # value whose encoding depends on which optional dependency happens to be
  # loaded is a value that encodes in development and raises in a release.
  defp encodable?(_value, depth) when depth < 0, do: false

  defp encodable?(value, _depth) when is_number(value) or is_boolean(value) or is_nil(value),
    do: true

  defp encodable?(value, _depth) when is_atom(value), do: true
  defp encodable?(value, _depth) when is_binary(value), do: String.valid?(value)

  defp encodable?(value, depth) when is_list(value),
    do: Enum.all?(value, &encodable?(&1, depth - 1))

  defp encodable?(value, depth) when is_map(value) and not is_struct(value) do
    Enum.all?(value, fn {key, member} ->
      encodable_key?(key) and encodable?(member, depth - 1)
    end)
  end

  defp encodable?(_value, _depth), do: false

  defp encodable_key?(key) when is_atom(key) or is_number(key), do: true
  defp encodable_key?(key) when is_binary(key), do: String.valid?(key)
  defp encodable_key?(_key), do: false

  defp check_string(_key, nil), do: :ok
  defp check_string(_key, value) when is_binary(value) and value != "", do: :ok
  defp check_string(:subject_id, value), do: {:error, {:invalid_option, :subject_id, value}}
  defp check_string(:event_id, value), do: {:error, {:invalid_option, :event_id, value}}

  defp check_occurred_at(nil), do: :ok
  defp check_occurred_at(%DateTime{}), do: :ok
  defp check_occurred_at(other), do: {:error, {:invalid_option, :occurred_at, other}}

  # A version 4 UUID from `:crypto.strong_rand_bytes/1`, rather than a
  # dependency. The server stores `event_id` as text and only requires it to be
  # unique per `(app_id, occurred_at)`, so the format is ours to choose; a UUID
  # is the one every other part of this system already speaks.
  defp uuid4 do
    <<a::48, _version::4, b::12, _variant::2, c::62>> = :crypto.strong_rand_bytes(16)

    <<a::48, 4::4, b::12, 2::2, c::62>>
    |> Base.encode16(case: :lower)
    |> insert_dashes()
  end

  defp insert_dashes(<<a::binary-8, b::binary-4, c::binary-4, d::binary-4, e::binary-12>>) do
    a <> "-" <> b <> "-" <> c <> "-" <> d <> "-" <> e
  end
end
