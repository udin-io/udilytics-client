defmodule UdilyticsClient.Noop do
  @moduledoc """
  The off switch, as a module.

  `UdilyticsClient.Config.impl/0` selects this when the client is disabled or
  not configured, so switching udilytics off costs a module dispatch and not a
  conditional at every call site. Nothing is built, nothing is validated and no
  process is involved — a host application's `config/test.exs` setting
  `enabled: false` really does mean *nothing happens*.
  """
  @behaviour UdilyticsClient.Behaviour

  @impl true
  def track(_name, _value, _opts), do: :ok
end
