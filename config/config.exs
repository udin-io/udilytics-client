import Config

if config_env() == :test do
  # The library's own tests never send anything by accident. Tests that
  # exercise delivery start their own buffer and point it at a `Req.Test` stub,
  # which is also exactly what a host application does.
  config :udilytics_client, enabled: false

  config :logger, level: :warning
end
