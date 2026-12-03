defmodule BackendAtlasWeb.RedisLabLive do
  @moduledoc "Distribuição por canal e padrão e fila local de cada assinante."
  use Phoenix.LiveComponent
  alias BackendAtlas.Capacity.{RedisLab, Room}
  alias BackendAtlas.Capacity.RedisLab.OutputBuffer
  alias BackendAtlas.Messaging.State

  @modes %{"exact" => :exact, "pattern" => :pattern, "both" => :both}
  @impl true
  def update(%{room: room} = assigns, socket) do
    lab = Map.get_lazy(room[:studies] || %{}, :redis, fn -> RedisLab.new(room) end)
    {:ok, socket |> assign(assigns) |> assign(lab: lab, retired: Map.get(lab, :retired, %{}))}
  end

  @impl true
  def handle_event("filter", %{"filter" => mode, "client" => raw}, socket)
      when is_map_key(@modes, mode) and is_binary(raw),
      do: issue(socket, raw, fn id -> {:mode, id, @modes[mode]} end)

  def handle_event("link", %{"client" => raw, "state" => state}, socket)
      when state in ["online", "offline"] and is_binary(raw),
      do: issue(socket, raw, fn id -> {:connected, id, state == "online"} end)

  def handle_event("socket_rate", %{"rate" => input}, socket) do
    rate =
      Enum.find(OutputBuffer.rates(), &(to_string(&1) == input))

    if rate, do: Room.study(socket.assigns.room_pid, :redis, {:socket_rate, rate})
    {:noreply, socket}
  end

  def handle_event("socket_reconnect", _, socket) do
    Room.study(socket.assigns.room_pid, :redis, :socket_reconnect)
    {:noreply, socket}
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  defp issue(socket, raw, command) do
    with {id, ""} <- Integer.parse(raw), true <- is_map_key(socket.assigns.lab.clients, id) do
      Room.study(socket.assigns.room_pid, :redis, command.(id))
    end

    {:noreply, socket}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <section
      id={@id}
      class="service-lab redis-lab"
      data-clients={map_size(@lab.clients)}
      aria-labelledby="redis-title"
    >
      <header class="sl-heading">
        <div>
          <h2 id="redis-title">Quem estava escutando?</h2>
          <p>
            Os IDs ímpares saem em <code>pedido.pago</code>
            e os pares em <code>pedido.cancelado</code>. Escolha os canais que cada cliente escuta e interrompa uma conexão.
          </p>
        </div>
        <span class="sl-mark">Redis Pub/Sub</span>
      </header>
      <div class="redis-clients">
        <section
          :for={{id, c} <- Enum.sort(@lab.clients)}
          class="redis-client"
          id={"redis-client-#{id}"}
          aria-labelledby={"redis-title-#{id}"}
        >
          <header>
            <div>
              <h3 id={"redis-title-#{id}"}>Assinante {id}</h3>
              <small class="redis-generation">Geração {Map.get(c, :generation, 1)}</small>
            </div>
            <span data-connected={to_string(c.connected and @lab.online)}>{if c.connected and
                                                                                @lab.online,
                                                                              do: "Conectado",
                                                                              else: "Desconectado"}</span>
          </header>
          <form phx-change="filter" phx-target={@myself}>
            <input type="hidden" name="client" value={id} /><label for={"redis-mode-#{id}"}>Assinatura</label>
            <select id={"redis-mode-#{id}"} name="filter"><option
              :for={
                {mode, title} <- [
                  exact: "Canal pedido.pago",
                  pattern: "Padrão pedido.*",
                  both: "Canal + padrão"
                ]
              }
              value={mode}
              selected={c.mode == mode}
            >
              {title}
            </option></select>
          </form>
          <dl class="redis-meters">
            <div>
              <dt>Chegaram ao cliente</dt><dd>{c.last_received}<small> /s</small></dd>
            </div>
            <div>
              <dt>Handler processou</dt><dd>{c.last_handled}<small> /s</small></dd>
            </div>
            <div>
              <dt>Em memória local</dt><dd data-k="pending">{c.pending}</dd>
            </div>
          </dl>
          <dl class="redis-totals">
            <div>
              <dt>Processadas no total</dt><dd data-k="handled">{c.handled}</dd>
            </div>
            <div>
              <dt>IDs em canal + padrão</dt><dd data-k="overlap">{c.overlaps}</dd>
            </div>
            <div>
              <dt>IDs publicados na ausência</dt><dd data-k="missed">{c.missed}</dd>
            </div>
            <div>
              <dt>Descartadas ao sair</dt><dd data-k="discarded">{c.discarded}</dd>
            </div>
          </dl>
          <button
            phx-click="link"
            phx-target={@myself}
            phx-value-client={id}
            phx-value-state={if c.connected, do: "offline", else: "online"}
            aria-pressed={to_string(!c.connected)}
            aria-label={
              if c.connected, do: "Desconectar assinante #{id}", else: "Reconectar assinante #{id}"
            }
          >
            {if c.connected, do: "Desconectar", else: "Reconectar"}
          </button>
        </section>
      </div>
      <section
        :if={map_size(@retired) > 0}
        id="redis-retired"
        class="redis-retired"
        aria-labelledby="redis-retired-title"
      >
        <h3 id="redis-retired-title">Assinantes retirados</h3>
        <ul>
          <li :for={{id, c} <- Enum.sort(@retired)} id={"redis-retired-#{id}"}>
            <strong>A{id} · geração {Map.get(c, :generation, 1)}</strong>
            <span>{c.handled} processadas</span>
            <span>{c.discarded} descartadas no total</span>
          </li>
        </ul>
        <p>
          Ao repor o assinante, uma nova geração retoma o filtro e os contadores. O buffer começa vazio.
        </p>
      </section>
      <BackendAtlasWeb.RedisSocket.panel
        state={RedisLab.output(@lab)}
        global_online={@lab.online}
        consumer_rate={@room.consumer_rate}
        target={@myself}
      />
      <section class="redis-wire" aria-labelledby="redis-wire-title">
        <h3 id="redis-wire-title">O que saiu pelo canal</h3>
        <p>
          Duas amostras mais recentes. O segundo indica quando o ID foi publicado.
          <code>message</code>
          identifica o canal exato e <code>pmessage</code>
          o padrão.
        </p>
        <p :if={@lab.recent == []}>Aguardando a próxima publicação da fonte.</p>
        <ul>
          <li :for={sample <- Enum.take(@lab.recent, 2)} id={"redis-id-#{sample.id}"}>
            <div class="redis-publication">
              <strong>{State.label(sample.id)}</strong>
              <span class="redis-time" aria-label={"Segundo #{sample.second}"}>t = {sample.second} s</span>
              <code>{RedisLab.channel(sample.id)}</code>
            </div>
            <dl class="redis-recipients">
              <div :for={{id, online, direct, pattern} <- sample.clients}>
                <dt>A{id} · G{Map.get(Map.get(sample, :generations, %{}), id, 1)}</dt>
                <dd>{delivery(online, direct, pattern)}</dd>
              </div>
            </dl>
          </li>
        </ul>
      </section>
      <details class="sl-details" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>Por que um mesmo ID pode aparecer duas vezes?</summary>
        <p>
          Um cliente que assina o canal e um padrão compatível recebe dois tipos de notificação para a mesma publicação. Desconecte só esse cliente e acompanhe o outro. Quando a conexão voltar, apenas as futuras publicações correspondentes chegarão.
        </p>
        <p>
          Cada geração corresponde a uma entrada no grupo de assinantes. Retirar um assinante descarta o buffer e suspende seus contadores. Reconectar um assinante que permanece no grupo conserva a geração.
        </p>
        <p>
          A bancada modela um único servidor, clientes que processam uma notificação por unidade de trabalho e descartam sua memória pendente ao encerrar a conexão. O contador de IDs ausentes usa a visão do simulador sobre a fonte. O Redis Pub/Sub não guarda esse histórico, nem oferece ACK, replay ou DLQ.
        </p>
        <p class="sl-sources">
          <a href="https://redis.io/docs/latest/develop/pubsub/#delivery-semantics">Garantia de entrega</a>
          <a href="https://redis.io/docs/latest/develop/pubsub/#messages-matching-both-a-pattern-and-a-channel-subscription">Canal e padrão na mesma conexão</a>
        </p>
      </details>
    </section>
    """
  end

  defp delivery(false, _direct, _pattern), do: "fora"
  defp delivery(true, 1, 1), do: "message + pmessage"
  defp delivery(true, 1, 0), do: "message"
  defp delivery(true, 0, 1), do: "pmessage"
  defp delivery(true, 0, 0), do: "sem correspondência"
end
