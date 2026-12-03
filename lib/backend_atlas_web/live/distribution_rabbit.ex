defmodule BackendAtlasWeb.DistributionRabbit do
  @moduledoc "Bancada de bindings, cópias e sinais do canal AMQP para os IDs da fonte."
  use Phoenix.LiveComponent

  alias BackendAtlas.Lab.RabbitRouting
  alias BackendAtlas.Messaging.State

  @exchanges %{"direct" => :direct, "topic" => :topic, "fanout" => :fanout}

  @impl true
  def mount(socket) do
    {:ok,
     assign(socket, config: %RabbitRouting{}, pinned: nil, pin_error: nil, binding_error: false)}
  end

  @impl true
  def update(input, socket) do
    pin = socket.assigns.pinned

    retain =
      input[:run_id] == socket.assigns[:run_id] and input[:scope] == socket.assigns[:scope] and
        (is_nil(pin) or pin <= input.published)

    socket = if retain, do: socket, else: assign(socket, pinned: nil, pin_error: nil)
    {:ok, socket |> assign(input) |> project()}
  end

  @impl true
  def handle_event("exchange", %{"exchange" => name}, socket) when is_map_key(@exchanges, name),
    do: change(socket, RabbitRouting.set_exchange(socket.assigns.config, @exchanges[name]))

  def handle_event("example", _, socket),
    do:
      change(socket, RabbitRouting.example(socket.assigns.config, socket.assigns.config.exchange))

  def handle_event("bindings", %{"a" => a, "b" => b}, socket) do
    case RabbitRouting.bind(socket.assigns.config, a, b) do
      {:ok, config} -> change(socket, config)
      :error -> {:noreply, assign(socket, binding_error: true)}
    end
  end

  def handle_event("signals", params, socket) do
    config = %{
      socket.assigns.config
      | mandatory: params["mandatory"] == "true",
        confirms: params["confirms"] == "true"
    }

    change(socket, config)
  end

  def handle_event("pin", %{"record_id" => input}, socket)
      when is_binary(input) and byte_size(input) <= 32 do
    with {id, ""} <- input |> String.trim() |> String.trim_leading("M") |> Integer.parse(),
         true <- id in 1..socket.assigns.published//1 do
      {:noreply, socket |> assign(pinned: id, pin_error: nil) |> project()}
    else
      _ ->
        {:noreply,
         assign(socket, pin_error: "Escolha um ID entre 1 e #{socket.assigns.published}.")}
    end
  end

  def handle_event("latest", _, socket),
    do: {:noreply, socket |> assign(pinned: nil, pin_error: nil) |> project()}

  def handle_event(_, _, socket), do: {:noreply, socket}

  defp change(socket, config),
    do: {:noreply, socket |> assign(config: config, binding_error: false) |> project()}

  defp project(socket) do
    %{config: config, mode: mode, published: count, pinned: pinned} = socket.assigns
    projection = RabbitRouting.project(config, mode, count)

    current =
      case RabbitRouting.locate(config, mode, count, pinned || count) do
        {:ok, event} -> event
        :error -> nil
      end

    assign(socket, projection: projection, current: current)
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div id={@id} class="amqp-routing">
      <div class="amqp-config">
        <form phx-change="exchange" phx-target={@myself}>
          <label for="dist-rabbit-exchange">Tipo de exchange</label>
          <select id="dist-rabbit-exchange" name="exchange">
            <option :for={x <- [:direct, :topic, :fanout]} value={x} selected={@config.exchange == x}>
              {x}
            </option>
          </select>
        </form>
        <form
          class="amqp-signals"
          phx-change="signals"
          phx-target={@myself}
          aria-label="Opções do produtor"
        >
          <label><input
            id="dist-rabbit-mandatory"
            name="mandatory"
            type="checkbox"
            value="true"
            checked={@config.mandatory}
          /> mandatory</label>
          <label><input
            id="dist-rabbit-confirms"
            name="confirms"
            type="checkbox"
            value="true"
            checked={@config.confirms}
          /> Publisher confirms</label>
          <input type="hidden" name="signals" value="configured" />
        </form>
      </div>
      <form id="dist-rabbit-bindings" class="amqp-bindings" phx-submit="bindings" phx-target={@myself}>
        <label :for={side <- [:a, :b]} for={"dist-rabbit-binding-#{side}"}>
          Binding {up(side)}
          <span>→ {if @mode == :shared, do: "fila única", else: "fila #{up(side)}"}</span>
          <input
            id={"dist-rabbit-binding-#{side}"}
            type="text"
            name={side}
            value={@config.bindings[side]}
            maxlength="120"
            spellcheck="false"
            autocomplete="off"
            aria-describedby="dist-rabbit-hint"
            aria-invalid={to_string(@binding_error)}
          />
        </label>
        <div>
          <button type="submit">Aplicar bindings</button>
          <button type="button" class="amqp-text-btn" phx-click="example" phx-target={@myself}>Usar exemplo {to_string(
            @config.exchange
          )}</button>
        </div>
      </form>
      <p class="amqp-hint" id="dist-rabbit-hint">
        {hint(@config.exchange)} Campo vazio remove o binding.
      </p>
      <p :if={@binding_error} class="amqp-error" role="alert">
        Use até 12 segmentos separados por ponto e 120 bytes por binding. Cada segmento aceita letras, números, hífen, sublinhado, * ou #.
      </p>

      <dl class="amqp-counters">
        <div>
          <dt>IDs roteados</dt><dd data-rabbit-count="routed">{@projection.routed}</dd>
        </div>
        <div>
          <dt>Cópias em filas</dt><dd data-rabbit-count="copies">{@projection.copies}</dd>
        </div>
        <div data-alert={to_string(@projection.unrouted > 0)}>
          <dt>IDs sem rota</dt><dd data-rabbit-count="unrouted">{@projection.unrouted}</dd>
        </div>
        <div>
          <dt>Retornos ao produtor</dt><dd data-rabbit-count="returns">{@projection.returns}</dd>
        </div>
      </dl>
      <div class="amqp-map" aria-label="Roteamento e atribuições acumuladas por consumidor">
        <div class="amqp-map-key"><b>Exchange</b><code>{@config.exchange}</code></div>
        <div class={["amqp-destinations", @mode == :shared && "is-shared"]}>
          <div
            :if={@mode == :shared}
            class="amqp-queue shared"
            data-hit={to_string(@current && @current.queues != [])}
          >
            Fila única
          </div>
          <div :for={side <- [:a, :b]} class={"amqp-lane side-#{side}"}>
            <div
              :if={@mode == :independent}
              class="amqp-queue"
              data-hit={to_string(@current && side in @current.queues)}
            >
              Fila {up(side)}
            </div>
            <div class="amqp-worker" data-hit={to_string(@current && side in @current.consumers)}>
              <span>Consumidor {up(side)}</span><strong data-rabbit-worker={side}>{@projection.deliveries[
                side
              ]}</strong>
              <small>IDs atribuídos</small>
              <i
                :if={@current && !@pinned && side in @current.consumers}
                class="amqp-arrival"
                id={"amqp-arrival-#{side}-#{@current.id}"}
                aria-hidden="true"
              />
            </div>
          </div>
        </div>
      </div>

      <section class="amqp-observation" aria-labelledby="dist-rabbit-obs">
        <header>
          <h3 id="dist-rabbit-obs">Percurso de uma publicação</h3>
          <form phx-submit="pin" phx-target={@myself}>
            <label for="dist-rabbit-pin">Acompanhar ID</label>
            <input
              id="dist-rabbit-pin"
              name="record_id"
              type="text"
              placeholder="Ex. M004"
              maxlength="30"
              spellcheck="false"
              autocomplete="off"
            />
            <button type="submit" disabled={@published == 0}>Localizar</button>
          </form>
        </header>
        <p :if={@pin_error} class="amqp-error" role="alert">{@pin_error}</p>
        <div :if={@current} id="dist-rabbit-event" data-rabbit-disposition={@current.disposition}>
          <div class="amqp-record">
            <strong id="dist-rabbit-id">{State.label(@current.id)}</strong>
            <code>{@current.key}</code><span>{disposition(@current.disposition)}</span>
            <button
              :if={@pinned}
              type="button"
              class="amqp-text-btn"
              phx-click="latest"
              phx-target={@myself}
            >Seguir o mais recente</button>
          </div>
          <dl class="amqp-path">
            <div>
              <dt>Bindings correspondentes</dt><dd>{names(@current.bindings, "Nenhum")}</dd>
            </div>
            <div>
              <dt>Destino da cópia</dt><dd>{queues(@current.queues)}</dd>
            </div>
            <div>
              <dt>Consumidores</dt><dd>{names(@current.consumers, "Nenhum")}</dd>
            </div>
            <div class="amqp-channel">
              <dt>Sinais ao produtor</dt>
              <dd id="dist-rabbit-signals">{signals(@current.signals)}</dd>
            </div>
          </dl>
        </div>
        <p :if={!@current} class="amqp-hint">
          A primeira publicação aparecerá aqui quando a origem emitir um ID.
        </p>
        <div
          :if={@projection.recent != []}
          class="amqp-recent"
          aria-label="Selecionar um dos cinco IDs recentes"
        >
          <span>Recentes</span>
          <button
            :for={e <- @projection.recent}
            id={"dist-rabbit-recent-#{e.id}"}
            type="button"
            data-routed={to_string(e.queues != [])}
            aria-pressed={to_string(@pinned == e.id)}
            aria-label={"#{State.label(e.id)}, #{e.key}, #{disposition(e.disposition)}"}
            phx-click="pin"
            phx-value-record_id={e.id}
            phx-target={@myself}
          >{State.label(e.id)}</button>
        </div>
      </section>
      <p class="amqp-source">
        A origem alterna <code>{Enum.join(RabbitRouting.keys(), ", ")}</code>.
        Os totais recalculam os {@published} IDs com os bindings atuais. O traço verde marca o percurso do ID em inspeção.
        O ACK do publisher confirma a decisão do broker. O ACK do consumidor confirma uma entrega ao broker.
      </p>
    </div>
    """
  end

  defp hint(:direct), do: "Direct compara a chave inteira. * e # são literais."
  defp hint(:topic), do: "Topic usa * para um segmento e # para zero ou mais segmentos."
  defp hint(:fanout), do: "Fanout envia uma cópia a cada fila vinculada e ignora a chave."
  defp up(:a), do: "A"
  defp up(:b), do: "B"
  defp names([], empty), do: empty
  defp names(sides, _), do: Enum.map_join(sides, " + ", &up/1)
  defp queues([]), do: "Nenhuma fila"
  defp queues([:shared]), do: "Fila única"
  defp queues(sides), do: Enum.map_join(sides, " + ", &("Fila " <> up(&1)))
  defp disposition(:returned), do: "Devolvida · NO_ROUTE"
  defp disposition(:discarded), do: "Descartada sem rota"
  defp disposition(:routed), do: "Roteada"
  defp signals([]), do: "Nenhum sinal"
  defp signals(signals), do: Enum.map_join(signals, " → ", &signal/1)
  defp signal(:basic_return), do: "basic.return"
  defp signal(:publisher_ack), do: "basic.ack"
end
