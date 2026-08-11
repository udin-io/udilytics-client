defmodule UdilyticsClient.Behaviour do
  @moduledoc """
  What a host application mocks when it wants to assert on *what it tracked*.

  The point of this behaviour is that a host application's tests should not
  have to think about HTTP at all. Delivery is already testable without a mock
  — `UdilyticsClient` speaks to udilytics through `Req`, so a host can stub the
  transport with `Req.Test` and keep `async: true` — but a test asserting "the
  checkout flow records `order.placed`" does not want a stubbed socket, it
  wants a recorded call.

      # test/support/mocks.ex
      Mox.defmock(MyApp.AnalyticsMock, for: UdilyticsClient.Behaviour)

      # config/test.exs
      config :udilytics_client, impl: MyApp.AnalyticsMock

      # the test
      expect(MyApp.AnalyticsMock, :track, fn "order.placed", 99.0, _opts -> :ok end)

  Call sites keep calling `UdilyticsClient.track/3`; only the module behind it
  changes. `:impl` outranks the `:enabled` switch precisely so this keeps
  working in an environment where sending is off.
  """

  @doc """
  Records that something happened.

  Implementations must return `:ok` and must not raise — a caller has no way to
  handle a failure to record telemetry, and nothing it could usefully do about
  one.
  """
  @callback track(name :: String.t(), value :: number() | nil, opts :: keyword()) :: :ok
end
