defmodule BackendAtlasWeb.LaneInstrument do
  @moduledoc false
  use Phoenix.LiveComponent

  alias BackendAtlas.Lab.Catalog
  import BackendAtlasWeb.LabIcons
  import BackendAtlasWeb.LaneMap

  @metrics [
    {:deliveries, "Entregas", "Tentativas de entrega, inclusive reentregas."},
    {:effects, "Efeitos", "Execuções do efeito de negócio no destino."},
    {:duplicates, "Repetições", "Efeitos adicionais aplicados para o mesmo ID."},
    {:missed, "Sem efeito", "IDs sem efeito e sem caminho de processamento neste perfil."}
  ]

  @impl true
  def mount(socket), do: {:ok, assign(socket, expanded: false, pin: nil, follow_id: nil)}

  @impl true
  def update(assigns, socket) do
    lane = assigns.lane
    messages = lane.messages
    pin = valid_id(messages, socket.assigns.pin)
    latest = List.last(messages)
    active = transition_id(lane) || valid_id(messages, socket.assigns.follow_id)
    follow = active || (latest && latest.id)
    focus = Enum.find(messages, &(&1.id == (pin || follow)))

    {:ok,
     socket
     |> assign(assigns)
     |> assign(
       pin: pin,
       follow_id: follow,
       focus: focus,
       expanded: socket.assigns.expanded and focus != nil,
       descriptor: Catalog.profile(lane.profile),
       letter: if(assigns.side == :left, do: "A", else: "B"),
       metrics: @metrics
     )}
  end

  @impl true
  def handle_event("inspect", _, socket) do
    {:noreply, update(socket, :expanded, &(!&1))}
  end

  def handle_event("pin", %{"record" => value}, socket) do
    messages = socket.assigns.lane.messages
    selected = Enum.find(messages, &(Integer.to_string(&1.id) == value))
    focus = selected || Enum.find(messages, &(&1.id == socket.assigns.follow_id))
    {:noreply, assign(socket, pin: selected && selected.id, focus: focus)}
  end

  defp valid_id(messages, id), do: if(Enum.any?(messages, &(&1.id == id)), do: id)

  defp transition_id(lane) do
    lane
    |> Map.get(:transition, [])
    |> Enum.reverse()
    |> Enum.find_value(& &1.message_id)
  end

  @impl true
  def render(assigns) do
    ~H"""
    <article class={["bench", "lane-instrument", "lane-#{@side}"]} id={"bench-#{@side}"}>
      <header class="instrument-heading">
        <div class="instrument-letter" aria-hidden="true">{@letter}</div>
        <form class="instrument-service" phx-change="profile">
          <input type="hidden" name="side" value={@side} />
          <label for={"profile-#{@side}"}>{@descriptor.category}</label>
          <span><select
            id={"profile-#{@side}"}
            name="profile"
            aria-label={"Serviço da bancada #{@letter}, #{@descriptor.category}"}
          >
            <option :for={p <- @profiles} selected={p.id == @lane.profile} value={p.id}>
              {p.short}
            </option>
          </select><.icon name={:chevron} size={15} /></span>
        </form>
        <div class="instrument-context">
          <div
            class={["instrument-status", !@lane.online && "disconnected", @lane.blocked && "blocked"]}
            title={connection_title(@lane)}
          >
            <i />{status(@lane)}
          </div>
          <span class="logical-clock" title="Tempo lógico da simulação">T + {@lane.clock}</span>
        </div>
      </header>
      <.canvas
        lane={@lane}
        side={@side}
        focus={@focus}
        animate={@animate}
      />
      <dl class="metrics" aria-label={"Resultados da bancada #{@letter}"}>
        <div
          :for={{key, label, hint} <- @metrics}
          title={hint}
          class={[
            @lane[key] == 0 && "zero",
            (key in [:duplicates, :missed] and @lane[key] > 0) && "attention"
          ]}
        >
          <dt><span>{label}</span></dt>
          <dd><span id={"reading-#{@side}-#{key}-#{@lane[key]}"}>{@lane[key]}</span></dd>
        </div>
      </dl>
      <div class="progress-reading">
        <span title="Registro de confirmação ou ponto de retomada"><.icon name={:layers} size={13} />{@lane.cursor}</span>
        <span :if={@lane.redeliveries > 0} class="relapse">↻ {@lane.redeliveries} {if @lane.redeliveries ==
                                                                                        1,
                                                                                      do: "reentrega",
                                                                                      else:
                                                                                        "reentregas"}</span>
      </div>
      <div
        :if={@policy_control or @lane.idempotent or @lane.suppressed > 0}
        class={["dedup-status", @policy_control && "policy-row", @lane.idempotent && "active"]}
      >
        <%= if @policy_control do %>
          <button
            type="button"
            role="switch"
            aria-checked={to_string(@lane.idempotent)}
            aria-label={"Efeito idempotente na bancada #{@letter}"}
            title="Aplicar o efeito uma única vez para cada ID no destino"
            phx-click="lane_policy"
            phx-value-side={@side}
            phx-value-enabled={to_string(!@lane.idempotent)}
            id={"policy-#{@side}"}
          >
            <i aria-hidden="true"></i> Efeito idempotente
          </button>
        <% else %>
          <.icon name={:check} size={13} /> {if @lane.idempotent,
            do: "Efeito idempotente",
            else: "Efeitos suprimidos"}
        <% end %>
        <strong>{@lane.suppressed} {if @lane.suppressed == 1, do: "suprimido", else: "suprimidos"}</strong>
      </div>
      <%= if @focus do %>
        <button
          type="button"
          class="record-toggle"
          id={"inspect-#{@side}"}
          phx-click="inspect"
          phx-target={@myself}
          aria-expanded={to_string(@expanded)}
          aria-controls={"record-#{@side}"}
          title={"Inspecionar #{@focus.label} na bancada #{@letter}"}
        >
          <span class={["record-key", @focus.missed && "lost", @focus.dead_letter && "held"]}>{@focus.label}</span>
          <span class="record-text"><strong>{@focus.payload}</strong><small>{condition(@focus, @lane)}</small></span>
          <span class="record-open">{if @expanded, do: "Fechar", else: "Inspecionar"}
          <.icon name={:chevron} size={15} /></span>
        </button>
        <div :if={@expanded} class="record-drawer" id={"record-#{@side}"}>
          <form :if={length(@lane.messages) > 1} phx-change="pin" phx-target={@myself}>
            <label for={"record-select-#{@side}"}>ID em foco</label>
            <select name="record" id={"record-select-#{@side}"}>
              <option value="auto" selected={is_nil(@pin)}>Acompanhar a ação</option>
              <option :for={msg <- @lane.messages} value={msg.id} selected={msg.id == @pin}>
                {msg.label} · {msg.payload}
              </option>
            </select>
          </form>
          <.live_component
            module={BackendAtlasWeb.MessageHistory}
            id={"history-#{@side}-#{@lane.profile}-#{@focus.id}"}
            message_id={@focus.id}
            label={@focus.label}
            events={@lane.events}
            positions={@lane.event_positions}
            instrument={@myself}
          />
          <dl class="record-facts">
            <div>
              <dt>Cópia no serviço</dt><dd>{storage(@focus, @lane.profile)}</dd>
            </div>
            <div>
              <dt>Cópia no cliente</dt><dd>{client(@focus.local)}</dd>
            </div>
            <div>
              <dt>Progresso deste ID</dt><dd>{checkpoint(@focus, @lane.profile)}</dd>
            </div>
            <div>
              <dt>Entregas / efeitos</dt><dd>{@focus.deliveries} / {@focus.effects}</dd>
            </div>
            <div :if={@focus.envelope}>
              <dt>Envelope SQS simulado</dt><dd>{@focus.envelope}</dd>
            </div>
            <div :if={@lane.dlq_enabled or @focus.dead_letter}>
              <dt>Falhas neste envelope</dt><dd>{@focus.failures}</dd>
            </div>
          </dl>
        </div>
      <% else %>
        <div class="record-empty">
          <.icon name={:packet} size={15} /> Aguardando a primeira publicação
        </div>
      <% end %>
    </article>
    """
  end

  defp status(%{online: false}), do: "Desconectado"
  defp status(%{blocked: true}), do: "Sem histórico"
  defp status(_), do: "Conectado"

  defp connection_title(%{blocked: true}),
    do: "A retomada precisa de histórico que saiu do oplog."

  defp connection_title(%{online: true}), do: "Consumidor conectado ao serviço."
  defp connection_title(_), do: "O consumidor está fora do ar."

  defp condition(%{dead_letter: true}, _), do: "Isolada na fila de falhas"
  defp condition(%{missed: true}, _), do: "Sem caminho para aplicar o efeito"
  defp condition(%{effects: n}, _) when n > 1, do: "Efeito repetido para o mesmo ID"

  defp condition(%{local: :handler, confirmed: true, effects: 0}, _),
    do: "Progresso confirmado antes do efeito"

  defp condition(%{local: :handler, effects: n}, _) when n > 0,
    do: "No handler · efeito registrado"

  defp condition(%{local: :handler}, _), do: "Em processamento no consumidor"
  defp condition(%{local: :buffer}, _), do: "No buffer do assinante"

  defp condition(%{effects: n, stored: true, covered: true}, _) when n > 0,
    do: "Efeito registrado · histórico retido"

  defp condition(%{eligible: true, deliveries: n}, _) when n > 0,
    do: "Disponível para nova entrega"

  defp condition(%{visible_in: n, stored: true}, %{profile: :sqs}) when n > 0,
    do: "Aguardando vencer a visibilidade"

  defp condition(%{effects: n}, _) when n > 0, do: "Efeito registrado no destino"
  defp condition(%{stored: true}, %{blocked: true}), do: "Retida · retomada bloqueada"
  defp condition(%{stored: true}, _), do: "Retida para consumo"
  defp condition(_, _), do: "Sem cópia disponível"

  defp storage(%{dead_letter: true}, _), do: "Fila de falhas"
  defp storage(_, :redis), do: "Canal sem retenção"
  defp storage(%{stored: false}, _), do: "Ausente"

  defp storage(msg, :sqs) when msg.visible_in > 0,
    do: "Fila · invisível por mais #{msg.visible_in} u.t."

  defp storage(_, profile) when profile in [:sqs, :rabbitmq], do: "Na fila de origem"
  defp storage(_, :kafka), do: "Na partição 0"
  defp storage(_, :mongo), do: "No oplog"

  defp client(:none), do: "Ausente"
  defp client(:buffer), do: "No buffer da assinatura"
  defp client(:handler), do: "Com o handler"
  defp checkpoint(_, :redis), do: "Canal sem confirmação"
  defp checkpoint(%{confirmed: true}, :rabbitmq), do: "basic.ack registrado"
  defp checkpoint(%{confirmed: true}, :sqs), do: "DeleteMessage registrado"
  defp checkpoint(%{covered: true}, :kafka), do: "ID anterior ao offset de retomada"
  defp checkpoint(%{covered: true}, :mongo), do: "ID coberto pela posição do observador"
  defp checkpoint(_, _), do: "Sem avanço registrado para o ID"
end
