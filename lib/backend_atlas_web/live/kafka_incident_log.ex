defmodule BackendAtlasWeb.KafkaIncidentLog do
  @moduledoc "Histórico de mudanças de líder, ISR e escrita de cada partição."
  use Phoenix.Component

  attr :events, :list, required: true

  def journal(assigns) do
    ~H"""
    <details
      class="ki-log"
      id="cap-kafka-incidents"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary><strong>Histórico do cluster</strong><span>{latest(@events)}</span></summary>
      <p :if={@events == []}>
        Desligue um broker para acompanhar a eleição e a disponibilidade por partição.
      </p>
      <ol :if={@events != []} aria-label="Últimas 12 alterações, da mais recente à mais antiga">
        <li :for={e <- @events} id={"ki-event-#{e.sequence}"}>
          <header><time>t+{e.second} s</time><strong>{cause(e.cause)}</strong></header>
          <p :if={e.changes == []}>
            As partições mantiveram o líder, o ISR e a disponibilidade de escrita.
          </p>
          <ul :if={e.changes != []}>
            <li :for={c <- e.changes}><b>P{c.id}</b><span>{change(c.before, c.after)}</span></li>
          </ul>
        </li>
      </ol>
    </details>
    """
  end

  attr :events, :list, required: true
  attr :broker, :integer, required: true

  def broker_note(assigns) do
    broker = assigns.broker
    event = Enum.find(assigns.events, &match?({:broker_online, ^broker, _}, &1.cause))
    assigns = assign(assigns, :event, event)

    ~H"""
    <div :if={@event} class="ki-broker-note" id={"ki-broker-#{@broker}"}>
      <p><strong>{cause(@event.cause)}</strong> em t+{@event.second} s</p>
      <ul :if={@event.changes != []}>
        <li :for={c <- @event.changes}><b>P{c.id}</b> · {change(c.before, c.after)}</li>
      </ul>
      <p :if={@event.changes == []}>
        As partições mantiveram o mesmo líder e ISR no instante da intervenção.
      </p>
    </div>
    """
  end

  defp latest([]), do: "Aguardando a primeira mudança"
  defp latest([last | _]), do: "t+#{last.second} s · #{cause(last.cause)}"
  defp cause({:broker_online, id, false}), do: "B#{id} desligado"
  defp cause({:broker_online, id, true}), do: "B#{id} religado"
  defp cause({:min_isr, n}), do: "ISR mínimo ajustado para #{n}"
  defp cause({:replication_factor, n}), do: "Fator de replicação ajustado para #{n}"
  defp cause({:brokers, 1}), do: "Layout com 1 broker"
  defp cause({:brokers, n}), do: "Layout com #{n} brokers"
  defp cause({:partitions, 1}), do: "Tópico de 1 partição selecionado"
  defp cause({:partitions, n}), do: "Tópico de #{n} partições selecionado"
  defp cause(:window), do: "Sincronização de réplicas"
  defp cause(_), do: "Configuração do cluster atualizada"

  defp change(nil, part),
    do:
      "#{leader(part.leader)} · ISR #{brokers(part.isr)} · #{if part.writable, do: "aceita escrita", else: "escrita bloqueada"}"

  defp change(_old, nil), do: "Saiu do mapa deste tópico"

  defp change(old, new) do
    [
      if(old.leader != new.leader, do: "#{leader(old.leader)} → #{leader(new.leader)}"),
      if(old.isr != new.isr, do: "ISR #{brokers(old.isr)} → #{brokers(new.isr)}"),
      if(old.writable != new.writable,
        do: if(new.writable, do: "escrita liberada", else: "escrita bloqueada")
      ),
      if(old.replicas != new.replicas, do: "cópias #{brokers(new.replicas)}")
    ]
    |> Enum.reject(&is_nil/1)
    |> Enum.join(" · ")
  end

  defp leader(nil), do: "sem líder"
  defp leader(id), do: "líder B#{id}"
  defp brokers([]), do: "vazio"
  defp brokers(ids), do: Enum.map_join(ids, " + ", &"B#{&1}")
end
