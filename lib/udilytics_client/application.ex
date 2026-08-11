defmodule UdilyticsClient.Application do
  @moduledoc """
  The client's supervision tree, and the one place it can refuse to start work.

  Two children, and **the order matters**:

    1. `Task.Supervisor` — where delivery attempts run. Started first, which
       means it is shut down *last*, which means `UdilyticsClient.Buffer`
       still has somewhere to run its final flush from while it is terminating.
       Reverse that and a graceful shutdown silently loses the tail, which is
       the one loss `terminate/2` exists to prevent.
    2. `UdilyticsClient.Buffer` — only when the client is switched on and
       configured. There is nothing for it to hold otherwise, and an idle
       GenServer waking on a timer is a thing a host application would
       reasonably wonder about in `:observer`.

  The task supervisor is started either way. It is one process with no timers,
  and starting it unconditionally means a test can start its own buffer without
  also having to know about the plumbing underneath it.

  A misconfigured client logs once, here, and then does nothing. It does not
  refuse to boot: an analytics library that can stop a deployment is a library
  teams remove.
  """
  use Application

  require Logger

  alias UdilyticsClient.Config

  @impl true
  def start(_type, _args) do
    warn_if_misconfigured()

    children =
      [{Task.Supervisor, name: UdilyticsClient.TaskSupervisor}] ++ buffer()

    Supervisor.start_link(children, strategy: :one_for_one, name: UdilyticsClient.Supervisor)
  end

  defp buffer do
    if Config.enabled?(), do: [UdilyticsClient.Buffer], else: []
  end

  defp warn_if_misconfigured do
    cond do
      not Application.get_env(:udilytics_client, :enabled, true) ->
        :ok

      Config.configured?() ->
        :ok

      true ->
        Logger.warning("""
        udilytics_client is switched on but not configured, so no events will be sent.
        Set both, or set `config :udilytics_client, enabled: false` to say so on purpose:

            config :udilytics_client,
              endpoint: "https://udilytics.udin.io",
              api_key: System.get_env("UDILYTICS_API_KEY")
        """)
    end
  end
end
