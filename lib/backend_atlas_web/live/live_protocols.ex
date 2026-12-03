defmodule BackendAtlasWeb.LiveProtocols do
  @moduledoc "Comparação de duas bancadas de protocolo observadas em um único frame da fonte."
  use Phoenix.Component

  alias BackendAtlas.Messaging.State
  alias BackendAtlasWeb.{LabNavigation, ProtocolPair, ServiceBench}
  import BackendAtlasWeb.LabIcons

  attr :room, :map, required: true
  attr :pair, :map, required: true
  attr :profiles, :list, required: true

  def panel(assigns) do
    batch = assigns.room.window_ids

    assigns =
      assign(assigns,
        panels: ProtocolPair.panels(assigns.room, assigns.pair),
        batch: batch_label(batch)
      )

    ~H"""
    <section id="ab-live-protocols" aria-labelledby="ab-live-title">
      <header class="ab-frame">
        <div>
          <h2 id="ab-live-title">Duas bancadas, uma fonte</h2>
          <p>
            As intervenções afetam o serviço escolhido. Cada painel mantém as unidades do seu protocolo.
          </p>
        </div>
        <div class="ab-frame-batch" aria-label="Lote oferecido pela fonte no último segundo">
          <span>Lote da fonte · t + {@room.second} s</span><strong id="ab-live-batch">{@batch}</strong>
        </div>
      </header>
      <p :if={!@room.online} class="ab-global-link">
        A conexão geral dos leitores está cortada nas duas bancadas.
      </p>
      <nav class="ab-mobile-index" aria-label="Ir para uma bancada">
        <a :for={p <- @panels} href={"#ab-live-#{p.side}"}>
          {String.upcase(to_string(p.side))} · {p.name} <span aria-hidden="true">↓</span>
        </a>
      </nav>
      <div class="ab-live-grid">
        <.lane :for={panel <- @panels} panel={panel} profiles={@profiles} />
      </div>
      <p class="ab-live-scope">
        Cada quadro reúne as leituras no mesmo segundo virtual. As contagens acumuladas de uma bancada começam quando ela é aberta. Selecionar o serviço do outro lado inverte as posições.
      </p>
    </section>
    """
  end

  attr :panel, :map, required: true
  attr :profiles, :list, required: true

  defp lane(assigns) do
    p = assigns.panel

    assigns =
      assign(assigns, x: p, label: String.upcase(to_string(p.side)), base: "ab-live-#{p.side}")

    ~H"""
    <section
      class="ab-live-lane"
      id={@base}
      aria-label={"Protocolo #{@label}: #{@x.name}"}
      tabindex="-1"
      data-service={@x.service}
    >
      <header class="ab-live-lane-head">
        <form phx-change="ab:profile">
          <input type="hidden" name="side" value={@x.side} />
          <label for={@base <> "-profile"}>Bancada {@label}</label>
          <select id={@base <> "-profile"} name="profile">
            <option :for={p <- @profiles} value={p.id} selected={p.id == @x.service}>{p.name}</option>
          </select>
        </form>
        <.link
          navigate={LabNavigation.path(:capacity) <> "?servico=#{@x.service}##{ServiceBench.anchor(@x.service)}"}
          id={@base <> "-open"}
          aria-label={"Abrir bancada completa de #{@x.name}"}
        >
          Bancada completa <.icon name={:arrow} size={15} />
        </.link>
      </header>
      <%= if @x.reading do %>
        <div class="ab-live-status" data-level={@x.reading.level}>
          <h3 id={@base <> "-status"}>{@x.reading.status}</h3>
          <p>{@x.reading.scope}</p>
        </div>
        <dl :if={@x.reading.metrics != []} class="ab-live-measures">
          <div :for={{key, label, value} <- @x.reading.metrics}>
            <dt>{label}</dt><dd data-reading={key}>
              {if is_nil(value), do: "—", else: value}<span :if={is_nil(value)} class="ab-silent">Sem janela observada</span>
            </dd>
          </div>
        </dl>
        <fieldset class="ab-live-switches">
          <legend>{@x.group}</legend>
          <p :if={@x.controls == []}>
            O token saiu do oplog. A bancada completa permite reabrir o cursor no fim.
          </p>
          <div
            :for={resource <- @x.controls}
            class="ab-live-resource"
            data-on={to_string(resource.on)}
          >
            <div><strong>{resource.label}</strong><small>{resource.note}</small></div>
            <div class="ab-resource-options" role="group" aria-label={"Estado de #{resource.label}"}>
              <button
                :for={choice <- resource.choices}
                type="button"
                id={@base <> "-" <> resource.key <> "-" <> choice.set}
                aria-label={"#{choice.label} · #{resource.label} na bancada #{@label}"}
                aria-pressed={to_string(choice.selected)}
                phx-click="ab:resource"
                phx-value-side={@x.side}
                phx-value-service={@x.service}
                phx-value-target={resource.key}
                phx-value-set={choice.set}
              >{choice.label}</button>
            </div>
          </div>
        </fieldset>
        <dl class="ab-live-details">
          <div :for={{label, value, unit, key} <- @x.extras}>
            <dt>{label} <small>{unit}</small></dt>
            <dd data-detail={key}>
              {if is_nil(value), do: "—", else: value}<span :if={is_nil(value)} class="ab-silent">Sem janela observada</span>
            </dd>
          </div>
        </dl>
      <% else %>
        <p class="ab-joining">Aguardando a conexão da bancada.</p>
      <% end %>
    </section>
    """
  end

  defp batch_label([]), do: "Nenhum ID nesta janela"
  defp batch_label([one]), do: State.label(one.id)

  defp batch_label(batch),
    do: "#{State.label(hd(batch).id)} – #{State.label(List.last(batch).id)}"
end
