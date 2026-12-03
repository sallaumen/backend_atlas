defmodule BackendAtlasWeb.MongoCollection do
  @moduledoc "Identidade da coleção observada e sequência de invalidação sob o mesmo namespace."
  use Phoenix.Component
  alias BackendAtlas.Capacity.MongoLab.Collection
  alias BackendAtlas.Messaging.State

  attr :state, :map, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    ~H"""
    <section class="mongo-collection" id="mongo-collection" aria-label="Coleção observada">
      <div class="mongo-namespace">
        <div>
          <span>Stream de coleção</span>
          <strong>estudo.pedidos</strong>
          <small id="mongo-generation">Geração {@state.generation}</small>
        </div>
        <button
          type="button"
          id="mongo-recreate"
          phx-click="recreate"
          phx-target={@target}
          aria-pressed={to_string(@state.armed)}
        >
          {if @state.armed, do: "Cancelar recriação", else: "Agendar drop e recriação"}
        </button>
      </div>
      <p :if={@state.armed} class="mongo-rotation-note">
        Antes da próxima escrita, a coleção será removida e criada novamente com o mesmo nome.
      </p>
      <ol
        :if={@state.latest}
        class="mongo-generation-steps"
        id="mongo-generation-steps"
        aria-label="Última recriação"
      >
        <li><small>1 · Drop</small><b>Geração {elem(@state.latest, 0)} removida</b></li>
        <li>
          <small>2 · Invalidate</small><b>Token {Collection.token_label(elem(@state.latest, 0))}</b>
        </li>
        <li><small>3 · Nova coleção</small><b>Geração {@state.generation} · mesmo nome</b></li>
      </ol>
    </section>
    """
  end

  attr :state, :map, required: true

  def marker(assigns) do
    {generation, before} = assigns.state.latest

    assigns =
      assign(assigns,
        token: Collection.token_label(generation),
        first: State.label(before + 1),
        retained: Map.has_key?(assigns.state.boundaries, generation)
      )

    ~H"""
    <span class="mongo-ddl-marker" data-retained={to_string(@retained)} id="mongo-retained-marker">
      <i aria-hidden="true"></i><b>{@token}</b>
      {if @retained, do: "retido", else: "fora do oplog"} · antes de {@first}
    </span>
    """
  end
end
