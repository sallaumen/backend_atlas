defmodule BackendAtlasWeb.RabbitMessage do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Messaging.State

  @labels %{
    offer: "Oferecida pelo produtor",
    confirm_publish: "Gravada na fila",
    deliver: "Entrega",
    redeliver: "Reentrega",
    returned: "Devolvida à fila",
    effect: "Efeito aplicado",
    duplicate: "Efeito repetido",
    suppressed: "Efeito suprimido",
    basic_ack: "basic.ack",
    auto_settled: "Liquidação no envio",
    lost: "Buffer descartado"
  }

  attr :trace, :map, required: true
  attr :target, :any, required: true

  def trail(assigns) do
    events =
      Enum.with_index(assigns.trace.events, fn event, index ->
        sequence = index + 1 + if(index == 0, do: 0, else: assigns.trace.omitted)

        Map.merge(event, %{
          sequence: sequence,
          route: route(event.kind),
          label: @labels[event.kind]
        })
      end)

    assigns = assign(assigns, events: events)

    ~H"""
    <section class="rb-message" aria-labelledby="rb-message-title">
      <header>
        <div>
          <h3 id="rb-message-title">Trajetória de uma mensagem</h3>
          <p id="rb-track-place">
            {if @trace.id, do: place(@trace), else: "Aguardando a próxima publicação da sala."}
          </p>
        </div>
        <button
          id="rb-track"
          type="button"
          phx-click="track"
          phx-target={@target}
          disabled={@trace.place == :next}
        >
          Seguir a próxima publicação
        </button>
      </header>
      <div :if={@trace.id} class="rb-sequence">
        <div class="rbs-head" aria-hidden="true">
          <span>Segundo · ação</span>
          <div><b>Produtor</b><b>Fila</b><b>Consumidor</b></div>
        </div>
        <ol id="rb-trace" aria-label={"Histórico de #{State.label(@trace.id)}"}>
          <li
            :for={{event, i} <- Enum.with_index(@events)}
            id={"rb-msg-#{@trace.id}-step-#{event.sequence}"}
            data-kind={event.kind}
            data-route={event.route}
            data-tag={if event[:delivery], do: event.delivery.tag}
            data-channel-epoch={if event[:delivery], do: event.delivery.epoch}
          >
            <small :if={i == 1 and @trace.omitted > 0} class="rbs-gap">{@trace.omitted} etapas intermediárias omitidas</small>
            <div class="rbs-step">
              <time>t+{event.time} s</time>
              <span>{event.label}<small :if={event.reader}> · C{event.reader}
              <%= if event[:delivery] do %>
                /G{event.delivery.epoch} · tag {event.delivery.tag}
              <% end %></small></span>
            </div>
            <div class="rbs-lanes" aria-hidden="true"><i></i></div>
            <span class="rbs-description">{actor(event.route)}</span>
          </li>
        </ol>
        <p class="rbs-key">
          A seta indica a direção da entrega ou do ACK. O ponto marca uma ação local. C1/G2 identifica a segunda abertura do canal C1. Cada canal numera suas próprias entregas.
        </p>
      </div>
    </section>
    """
  end

  defp route(:offer), do: :producer
  defp route(:confirm_publish), do: :publish
  defp route(event) when event in [:deliver, :redeliver], do: :deliver
  defp route(:basic_ack), do: :ack
  defp route(event) when event in [:returned, :auto_settled], do: :queue
  defp route(_), do: :consumer

  defp actor(:producer), do: "No produtor."
  defp actor(:publish), do: "Do produtor para a fila."
  defp actor(:deliver), do: "Da fila para o consumidor."
  defp actor(:ack), do: "Do consumidor para a fila."
  defp actor(:queue), do: "Ação na fila."
  defp actor(:consumer), do: "Ação no consumidor."

  defp place(t), do: "#{State.label(t.id)} · #{location(t.place)}"
  defp location(:publisher), do: "no produtor, aguardando confirmação"
  defp location(:ready), do: "pronta na fila"
  defp location({:buffer, id}), do: "aguardando o handler de C#{id}"
  defp location({:ack, id}), do: "processada por C#{id}, aguardando o ACK"
  defp location(:complete), do: "percurso concluído"
  defp location(:lost), do: "descartada do buffer local"
end
