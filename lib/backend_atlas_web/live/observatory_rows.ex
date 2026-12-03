defmodule BackendAtlasWeb.ObservatoryRows do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Lab.Catalog

  alias BackendAtlasWeb.{
    ObservatoryComparison,
    ObservatoryMap,
    ObservatoryQuarantine,
    ObservatoryTrace
  }

  import BackendAtlasWeb.LabIcons

  @surfaces %{
    sqs: {:queue, "Tópico e fila", "Fila SQS"},
    rabbitmq: {:exchange, "Exchange e fila", "Fila AMQP"},
    kafka: {:partition, "Log particionado", "Partições"},
    mongo: {:database, "Cursores independentes", "Oplog"},
    redis: {:channel, "Publicação por canal", "Canal"}
  }

  attr :row, :map, required: true
  attr :workers, :integer, required: true
  attr :mode, :string, required: true
  attr :selected, :boolean, required: true
  attr :pulses, :list, required: true
  attr :focus_detail, :boolean, default: false
  attr :production, :integer, required: true
  attr :running, :boolean, required: true
  attr :room, :map, required: true
  attr :room_pid, :any, required: true

  def row(assigns) do
    {icon, category, node} = Map.fetch!(@surfaces, assigns.row.id)
    assigns = assign(assigns, icon: icon, category: category, node: node)

    ~H"""
    <article id={"ob-row-#{@row.id}"} class={["ob-row", "ob-#{@row.id}", @selected && "is-inspected"]}>
      <div class={["ob-row-grid", @mode == "rules" && "ob-rules-grid", @mode == "id" && "ob-id-grid"]}>
        <button
          type="button"
          id={"ob-inspect-#{@row.id}"}
          class="ob-profile"
          phx-click="inspect"
          phx-value-service={@row.id}
          aria-expanded={to_string(@selected)}
          aria-controls={@selected && "ob-notes-#{@row.id}"}
          title={"Inspecionar #{@row.name}"}
        >
          <span class="ob-emblem"><.icon name={@icon} size={22} /></span>
          <span class="ob-service-name"><strong>{@row.name}</strong><small>{@category}</small></span>
          <.icon name={:chevron} class="ob-disclosure" size={13} />
        </button>
        <%= case @mode do %>
          <% "flow" -> %>
            <ObservatoryMap.pathway row={@row} node={@node} pulses={@pulses} />
            <div
              class="ob-capacity"
              data-label="Paralelismo"
              title="Leitores com atribuição possível entre os leitores configurados. O diagrama mostra quem está conectado e ocupado."
            >
              <strong>{@row.capacity}<span> / {@workers}</span></strong>
              <small>{capacity_label(@row)}</small>
            </div>
            <div
              class="ob-reading ob-output"
              data-label="No handler"
              title="A entrega é contada quando o handler recebe a cópia. O efeito é contado quando o trabalho é aplicado."
            >
              <span><b data-counter="delivered">{@row.delivered}</b> {noun(@row.delivered, "entrega")}</span><span><b data-counter="effects">{@row.effects}</b> {noun(
                @row.effects,
                "efeito"
              )}</span>
              <span :if={@row.duplicates > 0} class="ob-warn"><b data-counter="duplicates">{@row.duplicates}</b> {noun(
                @row.duplicates,
                "duplicado"
              )}</span>
            </div>
            <div
              class="ob-reading ob-failure"
              data-label="Falhas"
              data-quiet={to_string(@row.retries == 0 and @row.lost == 0 and @row.isolated == 0)}
            >
              <span
                class="ob-clean"
                aria-hidden="true"
                title="Nenhuma perda, retentativa ou mensagem na DLQ"
              >Sem perdas</span>
              <span class={@row.retries > 0 && "ob-warn"}><b data-counter="retries">{@row.retries}</b> {noun(
                @row.retries,
                "retentativa"
              )}</span>
              <span class={@row.lost > 0 && "ob-loss"}><b data-counter="lost">{@row.lost}</b> {noun(
                @row.lost,
                "perda"
              )}</span>
              <span :if={@row.isolated > 0} class="ob-quarantine"><b data-counter="isolated">{@row.isolated}</b>
              na DLQ</span>
            </div>
          <% "id" -> %>
            <ObservatoryComparison.cells trace={@row.trace} />
          <% "rules" -> %>
            <div class="ob-contract" data-label="Ponto forte">{@row.strength}</div>
            <div class="ob-contract" data-label="Limite deste perfil">{@row.tradeoff}</div>
            <div class="ob-contract ob-policy" data-label="Destino após falha">
              {@row.dlq_policy}
            </div>
        <% end %>
      </div>
      <div
        :if={@selected}
        id={"ob-notes-#{@row.id}"}
        class="ob-notes"
        role="region"
        aria-labelledby={"ob-inspect-#{@row.id}"}
      >
        <details
          :if={BackendAtlasWeb.ServiceBench.available?(@row.id)}
          class="ob-protocol"
          id={"ob-protocol-#{@row.id}"}
          phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
        >
          <summary>
            {BackendAtlasWeb.ServiceBench.title(@row.id)} <span>Experimento ao vivo</span>
          </summary>
          <BackendAtlasWeb.ServiceBench.bench profile={@row.id} room={@room} room_pid={@room_pid} />
        </details>
        <ObservatoryTrace.path
          trace={@row.trace}
          service={@row.id}
          focus={@focus_detail}
          production={@production}
          running={@running}
        />
        <ObservatoryQuarantine.panel
          :if={@row.id in [:sqs, :rabbitmq]}
          service={@row.id}
          items={@row[:quarantine] || []}
        />
        <details
          class="ob-contract-detail"
          phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
        >
          <summary>Contrato e documentação de {@row.name}</summary>
          <dl>
            <div>
              <dt>Armazenamento</dt><dd>{@row.storage}</dd>
            </div>
            <div :if={@mode != "rules"}>
              <dt>Ponto forte</dt><dd>{@row.strength}</dd>
            </div>
            <div :if={@mode != "rules"}>
              <dt>Limite</dt><dd>{@row.tradeoff}</dd>
            </div>
            <div :if={@mode != "rules"}>
              <dt>Após a falha</dt><dd>{@row.dlq_policy}</dd>
            </div>
          </dl>
          <details class="ob-sources" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
            <summary>Documentação do serviço</summary>
            <div class="ob-source-links">
              <a
                :for={source <- Catalog.profile(@row.id).sources}
                href={source.url}
                target="_blank"
                rel="noreferrer"
              >{source.label}<.icon name={:external} size={12} /></a>
            </div>
          </details>
        </details>
        <div class="ob-events">
          <h3>Últimas ações do serviço</h3>
          <p :if={@row.recent == []}>
            As ações aparecem conforme o serviço recebe e processa a carga.
          </p>
          <ol :if={@row.recent != []}>
            <li :for={event <- Enum.take(@row.recent, 5)}>
              <span class="ob-event-time">t+{event.tick}</span>
              <div>
                <strong>{ObservatoryTrace.phase(event.phase)}
                <span :if={event.id}>{event.id}</span><span :if={event.reader}>L{event.reader}</span></strong>
                <p>{event.detail}</p>
              </div>
            </li>
          </ol>
        </div>
      </div>
    </article>
    """
  end

  defp capacity_label(%{id: :kafka}), do: "com partição"

  defp capacity_label(%{id: id, capacity: n}) when id in [:redis, :mongo],
    do: noun(n, "independente")

  defp capacity_label(%{capacity: n}), do: noun(n, "concorrente")

  defp noun(1, name), do: name
  defp noun(_, name), do: name <> "s"
end
