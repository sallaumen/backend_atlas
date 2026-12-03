defmodule BackendAtlasWeb.Layouts do
  @moduledoc false
  use Phoenix.Component
  alias Phoenix.LiveView.JS

  def root(assigns) do
    ~H"""
    <!DOCTYPE html>
    <html lang={language(@conn.request_path)}>
      <head>
        <meta charset="utf-8" />
        <meta name="viewport" content="width=device-width, initial-scale=1" />
        <meta name="csrf-token" content={Plug.CSRFProtection.get_csrf_token()} />
        <meta name="theme-color" content="#173430" />
        <.live_title default="Backend Atlas">{assigns[:page_title]}</.live_title>
        <link rel="icon" type="image/svg+xml" href="/favicon.svg" />
        <link
          rel="preload"
          href="/assets/fonts/atkinson-next.ttf"
          as="font"
          type="font/ttf"
          crossorigin="anonymous"
        />
        <link rel="stylesheet" href="/assets/foundation.css" />
        <link rel="stylesheet" href="/assets/atlas.css" />
        <link rel="stylesheet" href="/assets/distribution.css" />
        <link rel="stylesheet" href="/assets/rabbit-routing.css" />
        <link rel="stylesheet" href="/assets/guide.css" />
        <link rel="stylesheet" href="/assets/observatory.css" />
        <link rel="stylesheet" href="/assets/lanes.css" />
        <link rel="stylesheet" href="/assets/capacity.css" />
        <link rel="stylesheet" href="/assets/capacity-inspection.css" />
        <link rel="stylesheet" href="/assets/capacity-topology.css" />
        <link rel="stylesheet" href="/assets/kafka-fleet.css" />
        <link rel="stylesheet" href="/assets/transport.css" />
        <link rel="stylesheet" href="/assets/connection-notice.css" />
        <link rel="stylesheet" href="/assets/live-protocols.css" />
        <link rel="stylesheet" href="/assets/service-lab.css" />
        <link rel="stylesheet" href="/assets/mongo-lab.css" />
        <link rel="stylesheet" href="/assets/rabbit-lab.css" />
        <link rel="stylesheet" href="/assets/brokers.css" />
        <link rel="stylesheet" href="/assets/messaging-labs.css" />
        <script type="module" src="/assets/atlas.js">
        </script>
      </head>
      <body>{@inner_content}</body>
    </html>
    """
  end

  defp language("/"), do: "en"
  defp language("/labs/mensageria/brokers/broadway" <> _), do: "en"
  defp language(_), do: "pt-BR"

  def laboratory(assigns) do
    ~H"""
    <div id="atlas-live-surface">
      <div id="atlas-connection-status" role="status" aria-live="polite" aria-atomic="true">
        <div
          id="atlas-connection-notice"
          hidden
          phx-disconnected={JS.remove_attribute("hidden")}
          phx-connected={JS.set_attribute({"hidden", ""})}
        >
          <div class="connection-notice-inner">
            <svg
              width="20"
              height="20"
              viewBox="0 0 24 24"
              fill="none"
              stroke="currentColor"
              stroke-width="1.8"
              stroke-linecap="round"
              stroke-linejoin="round"
              aria-hidden="true"
            >
              <path d="m3 3 18 18M2 8.5a18 18 0 0 1 3-1.7m4.5-1.4A18 18 0 0 1 22 8.5M5 12a12 12 0 0 1 4.2-2m5.5 0A12 12 0 0 1 19 12M8.5 15.5a6 6 0 0 1 5.2-1.1" />
              <circle cx="12" cy="19" r="1" fill="currentColor" stroke="none" />
            </svg>
            <p>
              <strong>Conexão com a sala interrompida.</strong>
              Os números desta tela estão congelados. Tentando reconectar…
            </p>
          </div>
        </div>
      </div>
      {@inner_content}
    </div>
    """
  end
end
