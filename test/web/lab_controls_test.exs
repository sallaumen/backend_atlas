defmodule BackendAtlasWeb.LabControlsTest do
  use ExUnit.Case, async: true
  import Phoenix.ConnTest
  import Phoenix.LiveViewTest, only: [render_component: 2]
  alias BackendAtlasWeb.{BrokerLive, RedisLabLive, SqsLabLive}

  @endpoint BackendAtlasWeb.Endpoint

  test "manual broker actions require a connected LiveView before accepting an order" do
    html = build_conn() |> get("/labs/mensageria/brokers") |> html_response(200)

    for id <- ~w(br-order br-publish br-receive br-commit br-interrupt br-replay) do
      assert html =~ ~r/<(?:input|button)\b[^>]*\bid="#{id}"[^>]*\bdisabled\b/
    end
  end

  test "collapsed failure panels are announced without a missing control target" do
    html = build_conn() |> get("/labs/mensageria?servico=rabbitmq") |> html_response(200)

    assert html =~ ~s(aria-controls="ob-notes-rabbitmq")
    assert html =~ ~s(id="ob-notes-rabbitmq")
    refute html =~ ~s(aria-controls="ob-notes-redis")
    refute html =~ ~s(aria-controls="ob-settings-panel")
  end

  test "a broker outage offers the command that starts the affected service" do
    for {service, command} <- [rabbit: "rabbitmq", kafka: "kafka"] do
      {:ok, socket} = BrokerLive.mount(%{}, %{}, %Phoenix.LiveView.Socket{})
      status = {:ok, {:error, :connection_lost}}
      {:noreply, socket} = BrokerLive.handle_async({:status, service}, status, socket)
      html = render_component(&BrokerLive.render/1, socket.assigns)
      assert html =~ "<code>bin/brokers up #{command}</code>"
    end
  end

  test "invalid numeric form fields leave the current study intact" do
    socket = %Phoenix.LiveView.Socket{}

    for value <- [nil, 2, ["2"], %{"id" => "2"}] do
      fields = %{"_target" => ["visibility"], "visibility" => value}
      assert {:noreply, ^socket} = SqsLabLive.handle_event("setting", fields, socket)

      filter = %{"client" => value, "filter" => "exact"}
      assert {:noreply, ^socket} = RedisLabLive.handle_event("filter", filter, socket)

      link = %{"client" => value, "state" => "offline"}
      assert {:noreply, ^socket} = RedisLabLive.handle_event("link", link, socket)
    end
  end
end
