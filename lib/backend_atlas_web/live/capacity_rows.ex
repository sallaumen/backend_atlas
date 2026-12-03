defmodule BackendAtlasWeb.CapacityRows do
  @moduledoc false
  use Phoenix.Component
  alias BackendAtlas.Lab.Catalog
  import BackendAtlasWeb.Format, only: [decimal: 1]
  import BackendAtlasWeb.LabIcons

  attr :view, :map, required: true
  attr :running, :boolean, required: true
  attr :profile, :atom, required: true
  attr :protocols, :map, default: %{}

  attr :mode, :atom, values: [:total, :change], default: :total

  def matrix(assigns) do
    series = Map.new(assigns.view.rows, &{&1.id, values(&1.history, assigns.mode)})
    ceiling = series |> Map.values() |> List.flatten() |> Enum.reduce(1, &max(abs(&1), &2))
    floor = if assigns.mode == :change, do: -ceiling, else: 0
    assigns = assign(assigns, series: series, ceiling: ceiling, floor: floor)

    ~H"""
    <section
      class="cap-matrix"
      id="cap-services"
      phx-hook="ServiceSelection"
      aria-labelledby="cap-matrix-title"
    >
      <header class="cap-subheading">
        <h2 id="cap-matrix-title" tabindex="-1">Consumo por serviço</h2>
        <span class="cap-linkstate" data-online={to_string(@view.online)}>
          <b id="cap-connection">{if @view.online,
            do: "leitores conectados",
            else: "leitores desconectados"}</b>
        </span>
        <a class="cap-mobile-chart" href="#cap-inspecao">
          <.icon name={:activity} size={15} /> Gráfico · {Catalog.profile(@profile).short}
        </a>
      </header>
      <p class="cap-model-scope" id="cap-model-scope">
        A tabela compara as cotas da fonte e dos leitores. Kafka inclui a disponibilidade dos brokers.
        Nos outros serviços, a bancada de protocolo mede as falhas em separado.
      </p>
      <div class="cap-history-tools">
        <.link
          id="cap-to-protocols"
          tabindex="0"
          class="cpt-entry"
          patch={path(@profile, @mode, :protocols)}
        >Estado dos protocolos →</.link>
        <nav class="cap-history-mode" aria-label="Escala do histórico de pendências">
          <span aria-hidden="true">Histórico</span>
          <.link
            :for={{mode, label} <- [total: "Total", change: "Variação"]}
            id={"cap-history-#{mode}"}
            patch={path(@profile, mode)}
            replace
            aria-current={mode == @mode && "true"}
            aria-controls="cap-history-table"
          >{label}</.link>
        </nav>
        <span :if={@mode == :change} class="cap-history-origin">Zero = primeira amostra da janela</span>
      </div>
      <table class="cap-table" id="cap-history-table" aria-describedby="cap-model-scope">
        <thead>
          <tr>
            <th scope="col">Serviço</th>
            <th scope="col">Teto</th>
            <th scope="col">Concluídos</th>
            <th scope="col">Pendentes</th>
            <th scope="col">Δ em 1 s</th>
            <th scope="col">
              {if @mode == :change, do: "Variação", else: "Histórico"}
              <span class="cap-time-axis">{@floor} a {@ceiling} IDs</span>
            </th>
          </tr>
        </thead>
        <tbody>
          <tr
            :for={row <- @view.rows}
            id={"cap-row-#{row.id}"}
            data-selected={to_string(@profile == row.id)}
          >
            <th scope="row">
              <.link
                patch={path(row.id, @mode)}
                replace
                class="cap-service-choice"
                aria-controls="cap-inspecao"
                aria-current={@profile == row.id && "true"}
                aria-label={"Inspecionar #{row.name}"}
              >
                <.icon name={service_icon(row.id)} size={17} class="cap-service-glyph" />
                <strong>{row.name}</strong><.icon name={:right} size={13} class="cap-service-caret" />
              </.link>
              <small>{strategy(row.strategy)} · {readers(row.active_workers)}</small>
              <small
                :if={warning = interruption(@protocols[row.id])}
                class="cap-row-protocol"
                data-level={warning.level}
              >
                Bancada · {warning.status}
              </small>
            </th>
            <td data-label="Teto">
              <b data-reading="capacity">{row.capacity}</b><span class="cap-unit">/s</span>
              <small :if={row.effective_capacity != row.capacity}>entrada sustentável {decimal(
                row.effective_capacity
              )}/s</small>
              <small :if={row.strategy == :fanout}>{row.copy_capacity} cópias/s</small>
            </td>
            <td data-label="Concluídos">
              <b data-reading="consumed">{row.consumed}</b><span class="cap-unit">/s</span>
              <small :if={row.strategy == :fanout}>{row.copies} cópias/s</small>
            </td>
            <td data-label="Pendentes">
              <b data-reading="backlog">{row.backlog}</b>
              <small :if={row.strategy == :fanout}>{row.pending_copies} cópias</small>
            </td>
            <td data-label="Δ em 1 s">
              <b class={["cap-delta", trend(row.delta)]} data-reading="delta">{signed(row.delta)}</b>
              <small :if={row.total_lost > 0}>{row.total_lost} IDs incompletos por perda</small>
              <small :if={row.strategy == :fanout and row.retired_copies > 0}>{row.retired_copies} cópias de leitores removidos</small>
            </td>
            <td class="cap-history-cell">
              <.history
                row={row}
                mode={@mode}
                values={Map.fetch!(@series, row.id)}
                floor={@floor}
                ceiling={@ceiling}
                second={@view.second}
                running={@running}
              />
            </td>
          </tr>
        </tbody>
      </table>
      <div class="cap-table-foot">
        <details class="cap-metric-key" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
          <summary>Como ler as medidas</summary>
          <p>
            O teto é a capacidade calculada com os leitores atuais. Concluídos e Δ em 1 s descrevem o último segundo fechado.
            Em assinaturas independentes, um ID só termina quando todos os seus destinos o processam. As curvas usam a mesma escala, de {@floor} a {@ceiling} IDs. Em Variação, cada linha começa em zero. Os valores seguintes mostram quantos IDs se acumularam ou saíram desde a primeira amostra visível.
          </p>
        </details>
        <span class="cap-history-span">Histórico · t + {max(0, @view.second - 23)} a {@view.second} s</span>
      </div>
    </section>
    """
  end

  attr :row, :map, required: true
  attr :mode, :atom, required: true
  attr :values, :list, required: true
  attr :floor, :integer, required: true
  attr :ceiling, :integer, required: true
  attr :second, :integer, required: true
  attr :running, :boolean, required: true

  defp history(assigns) do
    values = assigns.values
    last_index = length(values) - 1
    y_for = fn value -> 31 - 26 * (value - assigns.floor) / (assigns.ceiling - assigns.floor) end
    zero = y_for.(0)

    points =
      values
      |> Enum.with_index()
      |> Enum.map(fn {value, index} ->
        x = 165 - 161 * (last_index - index) / max(1, last_index)
        {x, y_for.(value)}
      end)

    {x, y} = List.last(points, {165, zero})

    assigns =
      assign(assigns,
        points: Enum.map_join(points, " ", fn {a, b} -> "#{a},#{b}" end),
        x: x,
        y: y,
        zero: zero,
        net: List.last(values, 0),
        first_second: max(0, assigns.second - max(last_index, 0))
      )

    ~H"""
    <svg
      class={["cap-spark", trend(if @mode == :change, do: @net, else: @row.delta)]}
      viewBox="0 0 170 36"
      preserveAspectRatio="none"
      role="img"
      aria-label={description(@mode, @values, @first_second, @second)}
    >
      <path d="M4 31H165 M4 18H165 M4 5H165" class="cap-grid-line" vector-effect="non-scaling-stroke" />
      <polygon
        :if={@points != ""}
        points={"4,#{@zero} #{@points} 165,#{@zero}"}
        class="cap-trend-area"
      />
      <path
        :if={@mode == :change}
        d={"M4 #{@zero}H165"}
        class="cap-spark-zero"
        vector-effect="non-scaling-stroke"
      />
      <polyline points={@points} class="cap-trend-line" vector-effect="non-scaling-stroke" />
      <path d={"M#{@x} #{@y}h.01"} class="cap-trend-point" vector-effect="non-scaling-stroke" />
      <path
        :if={@running}
        id={"cap-sample-#{@row.id}-#{@second}"}
        d={"M#{@x} #{@y}h.01"}
        class="cap-sample-ring"
        vector-effect="non-scaling-stroke"
      />
    </svg>
    <span :if={@mode == :change} class="cap-window-net">{signed(@net)} IDs</span>
    """
  end

  def path(profile, mode, :protocols), do: path(profile, mode) <> "&leitura=protocolos"
  def path(profile, mode, _reference), do: path(profile, mode)

  def path(profile, :total), do: "/labs/mensageria/capacidade?servico=#{profile}"
  def path(profile, :change), do: path(profile, :total) <> "&historico=variacao"

  defp values([first | _] = history, :change), do: Enum.map(history, &(&1 - first))
  defp values(history, _mode), do: history

  defp description(:change, values, first, last) do
    "Variação do saldo em IDs desde a primeira amostra em t + #{first} s. Até t + #{last} s: #{Enum.map_join(values, ", ", &signed/1)}."
  end

  defp description(:total, values, first, last) do
    "Total de pendentes em IDs, de t + #{first} s a t + #{last} s: #{Enum.join(values, ", ")}."
  end

  defp service_icon(:sqs), do: :queue
  defp service_icon(:rabbitmq), do: :exchange
  defp service_icon(:kafka), do: :partition
  defp service_icon(:mongo), do: :database
  defp service_icon(:redis), do: :channel

  defp interruption(%{level: level} = reading) when level in [:warn, :alert], do: reading
  defp interruption(_), do: nil

  defp strategy(:queue), do: "Fila compartilhada"
  defp strategy(:partitioned), do: "Grupo por partição"
  defp strategy(:fanout), do: "Destinos independentes"
  defp readers(1), do: "1 leitor apto"
  defp readers(n), do: "#{n} leitores aptos"
  defp trend(n) when n > 0, do: "rising"
  defp trend(n) when n < 0, do: "falling"
  defp trend(_n), do: "level"
  defp signed(n) when n > 0, do: "+#{n}"
  defp signed(n), do: Integer.to_string(n)
end
