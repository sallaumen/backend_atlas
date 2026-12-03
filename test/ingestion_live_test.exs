defmodule BackendAtlasWeb.IngestionLiveTest do
  use ExUnit.Case, async: true

  alias BackendAtlasWeb.IngestionLive
  alias Phoenix.LiveView.Socket

  test "replay and repair only apply to a selected run" do
    socket = %Socket{assigns: %{can_publish: true, busy: false, has_run: false}}

    for mode <- ["repeat", "repair"] do
      assert {:noreply, ^socket} =
               IngestionLive.handle_event("publish", %{"mode" => mode}, socket)
    end
  end

  test "a failed snapshot for a previous run cannot replace the current status" do
    socket = %Socket{assigns: %{run: "current", db_error: false}}

    assert {:noreply, ^socket} =
             IngestionLive.handle_async({:snapshot, "old"}, {:exit, :timeout}, socket)
  end
end
