defmodule BackendAtlasWeb.RabbitPublisher do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Capacity.RabbitLab.Publisher
  alias BackendAtlas.Messaging.State

  attr :publisher, :map, required: true
  attr :target, :any, required: true
  attr :receipts, :integer, required: true
  attr :acks, :integer, required: true

  def experiment(assigns) do
    ~H"""
    <section class="rb-publisher" aria-labelledby="rb-publisher-title">
      <div class="rb-publisher-head">
        <div>
          <h3 id="rb-publisher-title">O confirm chegou ao produtor?</h3>
          <p>
            Interrompa a resposta após a gravação na fila. O produtor vai repetir a publicação usando a mesma chave de negócio.
          </p>
        </div>
        <button
          type="button"
          phx-click="lose_confirm"
          phx-target={@target}
          id="rb-lose-confirm"
          disabled={not Publisher.available?(@publisher)}
        >Perder o próximo confirm</button>
      </div>
      <dl class="rb-handshakes" aria-label="Confirmações nos dois trechos do protocolo">
        <div>
          <dt><b>Fila → produtor</b><span>Publisher confirms recebidos</span></dt>
          <dd id="rb-confirmed">{@receipts}</dd>
        </div>
        <div>
          <dt><b>Consumidor → fila</b><span>Entregas confirmadas por basic.ack</span></dt>
          <dd id="rb-acks">{@acks}</dd>
        </div>
      </dl>
      <p id="rb-publish-status" class="rb-publish-status" role="status" aria-atomic="true">
        {status(@publisher)}
      </p>
      <div :if={@publisher.id} class="rb-envelopes" id="rb-publish-envelopes">
        <div :for={
          {name, mark} <- [
            {"Primeiro envelope", @publisher.original},
            {"Republicação", @publisher.copy}
          ]
        }>
          <strong>{name} · {State.label(@publisher.id)}</strong>
          <%= if mark do %>
            <ol>
              <li :for={e <- highlights(mark.events)}>
                <span>{label(e.kind)}</span><small>t + {e.time} s<span :if={e.reader}> · C{e.reader}</span></small>
              </li>
            </ol>
          <% else %>
            <small>Aguardando uma janela com maioria.</small>
          <% end %>
        </div>
      </div>
    </section>
    """
  end

  defp highlights(events) when length(events) > 4, do: [hd(events) | Enum.take(events, -3)]
  defp highlights(events), do: events

  defp status(%{phase: :idle}),
    do:
      "A fila pode receber dois envelopes mesmo quando o contador de reentregas do broker está em zero."

  defp status(%{phase: :armed}),
    do: "Perda armada para a próxima publicação admitida pela maioria."

  defp status(%{phase: :uncertain, id: id}),
    do:
      "#{State.label(id)} foi gravada. O produtor perdeu o confirm e ainda precisa repetir a publicação."

  defp status(%{phase: :retried, id: id}),
    do:
      "Dois envelopes com a chave #{State.label(id)}. O produtor recebeu a confirmação da segunda publicação."

  defp label(:confirm_lost), do: "Confirm perdido"
  defp label(:publisher_retry), do: "Republicada e confirmada"
  defp label(:deliver), do: "Entregue ao canal"
  defp label(:redeliver), do: "Reentregue pelo broker"
  defp label(:returned), do: "Devolvida à fila"
  defp label(:auto_settled), do: "Liquidada no envio"
  defp label(:effect), do: "Efeito aplicado"
  defp label(:duplicate), do: "Efeito repetido"
  defp label(:suppressed), do: "Efeito suprimido"
  defp label(:basic_ack), do: "basic.ack"
  defp label(:lost), do: "Perdida no cliente"
end
