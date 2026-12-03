defmodule BackendAtlasWeb.StudyRouteTest do
  use ExUnit.Case, async: true
  import Phoenix.ConnTest
  alias BackendAtlas.Capacity.Recipes
  @endpoint BackendAtlasWeb.Endpoint

  test "os links iniciais entregam o HTML da bancada e das hipóteses certas, inclusive antes do WebSocket" do
    for recipe <- Recipes.all() do
      conn = get(build_conn(), BackendAtlasWeb.StudyRecipe.path(recipe))
      html = html_response(conn, 200)
      assert html =~ ~s(id="#{recipe.anchor}")
      assert html =~ ~s(id="cap-row-#{recipe.service}" data-selected="true")
    end

    assert html_response(get(build_conn(), "/labs/mensageria/capacidade?servico=sqs"), 200) =~
             "sqs-heartbeat"
  end
end
