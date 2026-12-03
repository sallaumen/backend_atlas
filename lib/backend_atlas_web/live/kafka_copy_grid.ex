defmodule BackendAtlasWeb.KafkaCopyGrid do
  @moduledoc "Mostra, no mesmo quadro, a presença física e o fim persistido de cada réplica."
  use Phoenix.Component

  attr :room, :map, required: true
  attr :target, :any, default: nil

  def grid(assigns) do
    assigns = assign(assigns, :budget, Map.get(assigns.room, :catchup_rate, 0))

    ~H"""
    <section class="kcopy" id="cap-copy-grid" aria-labelledby="kcopy-title">
      <header>
        <div>
          <h3 id="kcopy-title">Onde estão as cópias?</h3>
          <p>Cada coluna é uma máquina. O fim do log é o próximo offset a gravar em cada cópia.</p>
        </div>
        <form phx-change="capacity:configure" phx-target={@target}>
          <label for="cap-catchup">Recuperação por cópia atrasada</label>
          <select name="catchup_rate" id="cap-catchup"><option
            :for={n <- [0, 1, 2, 4, 8, 16, 32]}
            value={n}
            selected={n == @budget}
          >
            {if n == 0, do: "Em uma janela", else: "#{n} offsets/s"}
          </option></select>
        </form>
      </header>
      <table aria-label="Papel e posição de cada cópia nas máquinas do cluster">
        <thead>
          <tr>
            <th scope="col">Partição</th><th :for={b <- @room.kafka_brokers} scope="col">
              B{b.id}<small>{if b.online, do: "ligado", else: "desligado"}</small>
            </th>
          </tr>
        </thead>
        <tbody>
          <tr :for={p <- @room.kafka_partitions}>
            <th scope="row">P{p.id}<small>fim {p.offset + p.backlog}</small></th>
            <td :for={b <- @room.kafka_brokers} data-copy={state(p, b)} id={"kcopy-p#{p.id}-b#{b.id}"}>
              <%= if b.id in p.replicas do %>
                <b>{label(state(p, b))}</b><small>fim {p.replica_ends[b.id]}<span :if={lag(p, b) > 0}> · {lag(
                  p,
                  b
                )} atrás</span></small>
                <i class="kcopy-track" aria-hidden="true"><i style={"width: #{filled(p,b)}%"}></i></i>
              <% else %>
                <span aria-label="Sem cópia nesta máquina">—</span>
              <% end %>
            </td>
          </tr>
        </tbody>
      </table>
      <details phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>Quando a réplica volta ao ISR?</summary>
        <p>
          A bancada considera o disco preservado e retira imediatamente o broker desligado do ISR. Quando ele retorna atrasado, copia até a quantidade configurada por segundo virtual enquanto o líder estiver disponível. Ele volta ao ISR ao igualar o fim confirmado ao término de uma janela.
        </p>
        <p>
          Se a origem inserir quatro registros/s em uma partição e a cópia recuperar dois/s, o atraso pode crescer após a reconexão. Reduza a produção para observar a recuperação. O Kafka real também acompanha os tempos de fetch e de sincronização da réplica.
          <a href="https://kafka.apache.org/43/configuration/broker-configs/#brokerconfigs_replica.lag.time.max.ms">Condição de atraso no Apache Kafka</a>
        </p>
      </details>
    </section>
    """
  end

  defp state(p, b) do
    cond do
      b.id not in p.replicas -> :empty
      !b.online -> :offline
      p.leader == b.id -> :leader
      b.id in p.isr -> :synced
      is_nil(p.leader) -> :waiting
      true -> :catching
    end
  end

  defp label(role),
    do:
      %{
        offline: "Disco offline",
        leader: "Líder",
        synced: "No ISR",
        waiting: "Sem líder",
        catching: "Copiando"
      }[role]

  defp lag(p, b), do: p.offset + p.backlog - p.replica_ends[b.id]

  defp filled(p, b),
    do:
      if(p.offset + p.backlog == 0,
        do: 100,
        else: 100 * p.replica_ends[b.id] / (p.offset + p.backlog)
      )
end
