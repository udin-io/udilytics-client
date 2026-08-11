defmodule UdilyticsClient.MixProject do
  use Mix.Project

  @version "0.1.0"

  def project do
    [
      app: :udilytics_client,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      description: "The Elixir client for udilytics: buffered, batched, never in the way.",
      docs: [main: "UdilyticsClient", extras: ["README.md"]]
    ]
  end

  def application do
    [
      mod: {UdilyticsClient.Application, []},
      extra_applications: [:logger]
    ]
  end

  defp deps do
    [
      {:req, "~> 0.5"},
      {:telemetry, "~> 1.0"},
      # Req's `:plug` adapter — and therefore `Req.Test` — is only available
      # when Plug is loaded. Host applications testing against this client with
      # `Req.Test` already have Plug; the library itself only needs it to test
      # its own delivery.
      {:plug, "~> 1.16", only: :test}
    ]
  end
end
