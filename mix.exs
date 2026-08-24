defmodule UdilyticsClient.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/udin-io/udilytics-client"

  def project do
    [
      app: :udilytics_client,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases(),
      description: "The Elixir client for udilytics: buffered, batched, never in the way.",
      source_url: @source_url,
      docs: [
        main: "UdilyticsClient",
        extras: ["README.md"],
        source_ref: "v#{@version}",
        source_url: @source_url
      ]
    ]
  end

  # `precommit` ends in `mix test`, which refuses to run outside the test
  # environment. Declaring it here runs the whole gate in `:test`, which also
  # means the warnings-as-errors compile covers the test files.
  def cli do
    [preferred_envs: [precommit: :test]]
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
      {:plug, "~> 1.16", only: :test},
      # The server cannot audit this package's dependency tree — it consumes it
      # as a git dependency, which `mix deps.audit` does not see through. So the
      # audit lives here, where the tree actually is. Small surface, but `req`
      # pulls in `finch`/`mint`/`hpax`, which is real transport code.
      {:mix_audit, "~> 2.1", only: [:dev, :test], runtime: false}
    ]
  end

  # The gate. Everything here must pass before a tag is cut, because the tag is
  # this package's only version number — the server pins it by ref.
  defp aliases do
    [
      precommit: [
        "compile --warnings-as-errors",
        "deps.unlock --unused",
        "format",
        "deps.audit",
        "test"
      ]
    ]
  end
end
