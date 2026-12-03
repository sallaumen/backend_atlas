defmodule BackendAtlasWeb do
  @moduledoc "Macros exclusivas da camada de apresentação."

  def live_view do
    quote do
      use Phoenix.LiveView
    end
  end

  defmacro __using__(which) when which in [:live_view] do
    apply(__MODULE__, which, [])
  end
end
