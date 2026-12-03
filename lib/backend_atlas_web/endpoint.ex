defmodule BackendAtlasWeb.Endpoint do
  @moduledoc "Interface HTTP de loopback. Os clientes JavaScript vêm dos pacotes Hex locais."
  use Phoenix.Endpoint, otp_app: :backend_atlas

  @session_options [
    store: :cookie,
    key: "_backend_atlas_session",
    signing_salt: "atlas-session-01",
    same_site: "Lax"
  ]

  socket "/live", Phoenix.LiveView.Socket, websocket: [connect_info: [session: @session_options]]

  plug Plug.Static, at: "/vendor/phoenix", from: :phoenix, only: ~w(phoenix.mjs)

  plug Plug.Static,
    at: "/vendor/live",
    from: :phoenix_live_view,
    only: ~w(phoenix_live_view.esm.js)

  plug Plug.Static, at: "/", from: :backend_atlas, only: ~w(assets favicon.svg caderno.html)

  if code_reloading? do
    plug Phoenix.CodeReloader
  end

  plug Plug.RequestId
  plug Plug.Session, @session_options
  plug BackendAtlasWeb.Router
end
