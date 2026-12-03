defmodule BackendAtlasWeb.HomeController do
  @moduledoc false
  use Phoenix.Controller, formats: [:html]

  def index(conn, _params) do
    conn
    |> put_layout(false)
    |> render(:index, page_title: "Backend Atlas · Messaging labs")
  end
end
