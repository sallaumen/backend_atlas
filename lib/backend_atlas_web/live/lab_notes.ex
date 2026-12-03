defmodule BackendAtlasWeb.LabNotes do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Lab.Catalog
  import BackendAtlasWeb.LabIcons

  @guide_fields [
    {"Percurso", :topology},
    {"Armazenamento", :storage},
    {"Ponto de retomada", :checkpoint},
    {"Ponto forte", :strength},
    {"Cuidados", :tradeoff}
  ]

  attr :side, :atom, required: true
  attr :lane, :map, required: true

  def last_event(assigns) do
    assigns = assign(assigns, :event, List.last(assigns.lane.events))

    ~H"""
    <article class={["readout", "readout-#{@side}"]}>
      <span class="readout-key">{letter(@side)}</span>
      <%= if @event do %>
        <div>
          <strong>{@event.message}</strong><p>{@event.detail}</p>
        </div>
        <span class="t-clock">t+{@event.time}</span>
      <% else %>
        <div>
          <strong>{Catalog.profile(@lane.profile).short}</strong><p>Aguardando a primeira ação.</p>
        </div>
      <% end %>
    </article>
    """
  end

  attr :side, :atom, required: true
  attr :lane, :map, required: true
  attr :result, :string, required: true

  def finding(assigns) do
    ~H"""
    <article class={["readout", "readout-#{@side}"]}>
      <span class="readout-key">{letter(@side)}</span>
      <div>
        <strong>{Catalog.profile(@lane.profile).short}</strong><p>{@result}</p>
      </div>
    </article>
    """
  end

  attr :v, :map, required: true
  attr :tab, :atom, required: true
  attr :playing, :boolean, default: false

  attr :focus_frame, :integer, default: nil

  def notes(%{tab: :timeline} = assigns) do
    ~H"""
    <.live_component
      module={BackendAtlasWeb.TimelineLive}
      id="ab-timeline"
      v={@v}
      playing={@playing}
      focus_frame={@focus_frame}
    />
    """
  end

  def notes(%{tab: :guide} = assigns) do
    assigns =
      assigns
      |> assign(:profiles, [
        Catalog.profile(assigns.v.left.profile),
        Catalog.profile(assigns.v.right.profile)
      ])
      |> assign(:choices, Catalog.profiles())
      |> assign(:fields, @guide_fields)

    ~H"""
    <.live_component module={BackendAtlasWeb.FailureGuide} id="guia-destinos" />
    <details
      id="guide-pair"
      class="pair-guide"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary>Comparar propriedades de dois serviços</summary>
      <section class="guide-sheet" aria-label="Quadro comparativo dos perfis">
        <header class="sheet-header">
          <h2>Perfis em estudo</h2>
          <button type="button" class="btn" phx-click="navigate" phx-value-tab="bench">Simular este par
          <.icon name={:right} size={14} /></button>
        </header>
        <table class="guide-table">
          <thead>
            <tr>
              <th scope="col" class="guide-criterion">Propriedade</th>
              <th :for={{profile, side} <- Enum.zip(@profiles, [:left, :right])} scope="col">
                <form phx-change="profile" class="guide-chooser">
                  <span class={[
                    "trace-key",
                    if(side == :left, do: "trace-key-a", else: "trace-key-b")
                  ]}>{letter(side)}</span>
                  <input type="hidden" name="side" value={side} />
                  <span class="select-wrap">
                    <select
                      name="profile"
                      id={"guide-profile-#{side}"}
                      aria-label={"Serviço #{letter(side)} no guia"}
                    >
                      <option :for={p <- @choices} value={p.id} selected={p.id == profile.id}>
                        {p.short}
                      </option>
                    </select><.icon name={:chevron} size={14} />
                  </span>
                </form>
              </th>
            </tr>
          </thead>
          <tbody>
            <tr :for={{label, field} <- @fields}>
              <th scope="row">{label}</th>
              <td :for={profile <- @profiles}>{field_value(profile, field)}</td>
            </tr>
            <tr class="source-row">
              <th scope="row">Fontes oficiais</th>
              <td :for={profile <- @profiles}>
                <div class="sources">
                  <a
                    :for={source <- profile.sources}
                    href={source.url}
                    target="_blank"
                    rel="noopener noreferrer"
                  >{source.label}<.icon name={:external} size={12} /></a>
                </div>
              </td>
            </tr>
          </tbody>
        </table>
      </section>
    </details>
    <div class="guide-extras">
      <details
        id="guide-glossary"
        class="glossary"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>Como interpretar os contadores <.icon name={:chevron} size={16} /></summary>
        <dl>
          <div>
            <dt>Entrega</dt><dd>
              Cada chegada ao consumidor conta, inclusive uma nova tentativa do mesmo ID.
            </dd>
          </div>
          <div>
            <dt>Efeito</dt><dd>
              Cada execução do trabalho conta. Aplicar de novo o efeito para o mesmo ID marca uma repetição.
            </dd>
          </div>
          <div>
            <dt>Sem efeito</dt><dd>
              O consumidor já perdeu o caminho de processamento para aquele ID.
            </dd>
          </div>
          <div>
            <dt>Tempo virtual</dt><dd>
              Avança pelos comandos de relógio e retenção. A velocidade de reprodução muda o ritmo da visualização.
            </dd>
          </div>
        </dl>
      </details>
    </div>
    """
  end

  defp field_value(profile, :topology), do: Enum.join(profile.topology, " → ")
  defp field_value(profile, key), do: Map.fetch!(profile, key)
  defp letter(:left), do: "A"
  defp letter(:right), do: "B"
end
