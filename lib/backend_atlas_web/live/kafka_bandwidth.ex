defmodule BackendAtlasWeb.KafkaBandwidth do
  @moduledoc "Bancada de quota por broker para um mesmo grupo de clientes Kafka."
  use Phoenix.Component

  alias BackendAtlas.Capacity.KafkaCapacity
  import BackendAtlasWeb.Format, only: [decimal: 1]

  attr :view, :map, required: true
  attr :target, :any, default: nil

  def panel(assigns) do
    view = assigns.view
    limit = Map.get(view, :fetch_kib, 0)
    row = Enum.find(view.rows, &(&1.id == :kafka))
    brokers = Map.get(view, :kafka_last_brokers, view.kafka_brokers)
    last_limit = Map.get(view, :kafka_last_fetch_kib, limit)
    scale = max(1, max(last_limit, Enum.max_by(brokers, & &1.consumed).consumed))

    assigns =
      assign(assigns,
        limit: limit,
        last_limit: last_limit,
        brokers: brokers,
        row: row,
        scale: scale,
        forecasts: KafkaCapacity.placements(view)
      )

    ~H"""
    <section class="kf-budget" id="cap-kafka-budget" aria-labelledby="cap-budget-title">
      <header>
        <div>
          <h3 id="cap-budget-title">O que muda com mais brokers?</h3>
          <p>
            As partições distribuem o trabalho do grupo. Os brokers hospedam os dados e servem as leituras. Um segundo broker pode oferecer mais banda quando passa a liderar partições que têm tráfego.
          </p>
        </div>
        <a
          href="/labs/mensageria/capacidade?servico=kafka&ensaio=banda#cap-kafka-budget"
          target="_blank"
          rel="noopener"
          class="kf-study-link"
          id="cap-open-bandwidth"
        >Experimentar 1 × 2 brokers <small>nova aba</small></a>
      </header>
      <div class="kf-budget-grid">
        <div>
          <form phx-change="capacity:configure" phx-target={@target}>
            <label for="cap-fetch-kib">Banda de leitura por broker</label>
            <select id="cap-fetch-kib" name="fetch_kib"><option
              :for={n <- [0, 1, 2, 4, 8, 16, 32, 64]}
              value={n}
              selected={@limit == n}
            >
              {if n == 0, do: "Sem limite no modelo", else: "#{n} KiB/s"}
            </option></select>
          </form>
          <p>
            Cada ID tem 1 KiB. Os {@view.workers} leitores usam a mesma identidade de quota. Com a atribuição atual, o teto de leitura do grupo é <strong id="cap-fetch-ceiling">{@row.capacity} IDs/s</strong>.
          </p>
        </div>
        <ul aria-label="Leituras servidas no último segundo">
          <li
            :for={b <- @brokers}
            data-saturated={to_string(@last_limit > 0 and b.consumed >= @last_limit)}
          >
            <span>B{b.id}<small :if={b[:removed]} title="Este broker saiu depois da janela medida">†</small></span>
            <i aria-hidden="true"><i style={"width: #{100 * b.consumed / @scale}%"}></i></i>
            <strong data-fetch-broker={b.id}>{b.consumed} <small>KiB/s</small></strong>
          </li>
        </ul>
      </div>
      <p :if={Enum.any?(@brokers, & &1[:removed])} class="kf-history-note">
        † O broker saiu da configuração depois de atender esta janela. A leitura já servida continua na medição.
      </p>
      <p :if={@last_limit != @limit} class="kf-history-note">
        A nova banda começa na próxima janela. As barras mostram o segundo anterior.
      </p>
      <details
        class="kf-forecast"
        id="kf-forecast"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>Prever 1, 2 e 3 brokers com estas partições</summary>
        <p>
          Três clusters ligados, com o mesmo grupo, a mesma chave de distribuição e as mesmas cotas. Cada coluna começa com líderes distribuídos e todas as cópias em dia.
        </p>
        <table>
          <caption>
            Projeção da configuração · {@view.partitions} partições · {@view.workers} leitores
          </caption>
          <thead>
            <tr>
              <th scope="col">Configuração</th><th :for={f <- @forecasts} scope="col">
                {f.brokers} {if f.brokers == 1, do: "broker", else: "brokers"}
              </th>
            </tr>
          </thead>
          <tbody>
            <tr>
              <th scope="row">Brokers que lideram chaves ativas</th><td :for={f <- @forecasts}>
                {f.leaders}
              </td>
            </tr>
            <tr>
              <th scope="row">Partições ativas em B1, B2, B3</th><td :for={f <- @forecasts}>
                {Enum.join(f.keys_per_broker, " · ")}
              </td>
            </tr>
            <tr class="kf-forecast-rate">
              <th scope="row">Entrada sustentável <small>IDs/s</small></th><td
                :for={f <- @forecasts}
                id={"kf-projected-#{f.brokers}"}
              >
                {decimal(f.sustainable)}
              </td>
            </tr>
            <tr>
              <th scope="row">Cópias por partição / ISR mínimo</th><td :for={f <- @forecasts}>
                {f.rf} / {f.min_isr}
              </td>
            </tr>
            <tr>
              <th scope="row">Cortes garantidos para escrita¹</th><td :for={f <- @forecasts}>
                {f.tolerance}
              </td>
            </tr>
          </tbody>
        </table>
        <p>
          ¹ Com <code>acks=all</code>
          e controlador disponível, qualquer conjunto de até RF − ISR mínimo brokers pode cair e cada partição ainda terá as cópias necessárias para aceitar escrita após a eleição. O fator e o ISR mínimo se ajustam quando há menos brokers que as cópias solicitadas.
        </p>
      </details>
      <details phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>Partições, banda e redundância</summary>
        <p>
          Com quatro partições, quatro leitores de 4/s e banda de 4 KiB/s, um único broker serve no máximo quatro registros por segundo. Distribuir líderes entre dois brokers permite até oito. Se a chave enviar tudo à P0, a leitura das novas mensagens continuará concentrada em um líder.
        </p>
        <p>
          Réplicas permitem eleger outro líder após uma queda. O cenário usa leituras no líder, registros do mesmo tamanho e turnos de um segundo. A quota efetiva do Kafka depende da identidade dos clientes, tamanhos e janelas de medição. O modelo omite compressão, custo de replicação e leitura a partir de réplicas próximas.
        </p>
        <a href="https://kafka.apache.org/43/design/design/#network-bandwidth-quotas">Quotas de banda por broker no Apache Kafka</a>
      </details>
    </section>
    """
  end
end
