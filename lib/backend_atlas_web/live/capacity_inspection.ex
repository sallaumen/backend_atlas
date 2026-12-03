defmodule BackendAtlasWeb.CapacityInspection do
  @moduledoc "Leitura de um serviço em IDs de negócio, a partir da última janela fechada."
  use Phoenix.Component

  alias BackendAtlas.Capacity.Drain
  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LabIcons

  attr :view, :map, required: true
  attr :row, :map, required: true
  attr :protocol, :map, default: nil

  def detail(assigns) do
    %{view: view, row: row} = assigns

    assigns =
      assign(assigns,
        arrived: Map.get(row, :admitted, length(view.window_ids)),
        drain: Drain.estimate(view, row),
        opening: row.backlog - row.delta
      )

    ~H"""
    <aside id="cap-inspecao" class="cap-inspection" tabindex="-1" aria-labelledby="cap-inspect-title">
      <header class="inspect-heading">
        <h2 id="cap-inspect-title">{@row.name}</h2>
        <span class="cap-window-tag">t + <b>{@view.second}</b> s</span>
      </header>
      <section
        id="cap-protocol-reading"
        class="protocol-reading"
        data-level={if @protocol, do: @protocol.level, else: :waiting}
        aria-labelledby="cap-protocol-heading"
      >
        <div class="protocol-heading">
          <h3 id="cap-protocol-heading">Bancada de protocolo</h3>
          <a
            :if={BackendAtlasWeb.ServiceBench.available?(@row.id)}
            id="cap-inspect-controls"
            href={"##{BackendAtlasWeb.ServiceBench.anchor(@row.id)}"}
            class="inspect-protocol"
          >{if @row.id == :kafka, do: "Ver partições", else: "Ver controles"}
          <.icon name={:right} size={13} /></a>
        </div>
        <%= if @protocol do %>
          <p class="protocol-state" id="cap-protocol-state">{@protocol.status}</p>
          <p class="protocol-scope">{@protocol.scope}</p>
          <p :if={@protocol[:note]} class="cpt-warning">{@protocol.note}</p>
          <dl :if={@protocol.metrics != []} class="protocol-metrics">
            <div :for={{key, label, value} <- @protocol.metrics}>
              <dt>{label}</dt><dd data-protocol={key}>{if is_nil(value), do: "—", else: value}
                <span :if={is_nil(value)} class="protocol-silent">Sem janela observada</span></dd>
            </div>
          </dl>
        <% else %>
          <p class="protocol-scope">Aguardando a abertura da bancada.</p>
        <% end %>
      </section>
      <div class="inspect-flux">
        <h3 class="inspect-model-title">
          {if @row.id == :kafka, do: "Vazão do tópico", else: "Modelo de referência"}
        </h3>
        <dl class="inspect-values">
          <div>
            <dt>
              <i class="inspect-key in" />{if @row.id == :kafka,
                do: "Aceitos no tópico",
                else: "Publicados"}
            </dt>
            <dd data-inspect="arrived">{@arrived}</dd>
          </div>
          <div>
            <dt><i class="inspect-key out" />Concluídos</dt>
            <dd data-inspect="consumed">{@row.consumed}</dd>
          </div>
          <div>
            <dt>Pendentes</dt>
            <dd data-inspect="backlog">{@row.backlog}</dd>
          </div>
        </dl>
        <.rates
          incoming={Map.get(@row, :admitted_history, @view.arrival_history)}
          completed={@row.consumed_history}
          second={@view.second}
          capacity={@row.capacity}
        />
      </div>
      <div id="cap-inspect-balance" class="inspect-balance">
        <strong>{balance_label(@row, @view.second)}</strong>
        <span>{@opening} anteriores + {@arrived} publicados − {@row.consumed} concluídos<span :if={
          @row.lost > 0
        }> − {@row.lost} perdidos</span>
        = <b>{@row.backlog}</b>
        pendentes.</span>
        <span :if={Map.get(@row, :rejected, 0) > 0}>
          {@row.rejected} tentativas de publicação foram recusadas antes de entrar no log.
        </span>
        <span :if={@row.strategy == :fanout}>{@row.copies} cópias processadas para {@row.consumed} IDs completos nesta janela.</span>
      </div>
      <.waiting
        :if={Map.has_key?(@row, :waiting)}
        stats={@row.waiting}
        strategy={@row.strategy}
      />
      <div class="inspect-drain">
        <dl>
          <dt><.icon name={:clock} size={15} /> Drenagem com a origem em zero</dt>
          <dd id="cap-drain">{drain_label(@drain)}</dd>
        </dl>
        <button
          :if={@view.producer_rate > 0 and @row.backlog > 0}
          id="cap-drain-source"
          class="inspect-zero"
          type="button"
          phx-click="capacity:drain"
          title="Zerar a origem para observar a drenagem"
        >
          Zerar a origem <.icon name={:right} size={13} />
        </button>
      </div>
      <div class="inspect-links">
        <.link navigate={"/labs/mensageria?servico=#{@row.id}"} id="cap-inspect-failures">
          Ver entregas e falhas <.icon name={:arrow} size={15} />
        </.link>
        <a class="inspect-back" href={"#cap-row-#{@row.id}"}>Voltar à tabela</a>
      </div>
    </aside>
    """
  end

  attr :stats, :map, required: true
  attr :strategy, :atom, required: true

  defp waiting(assigns) do
    oldest = assigns.stats.oldest

    assigns =
      assign(assigns,
        age: oldest && oldest.age,
        oldest_id: oldest && oldest.id,
        scale: max(seconds(assigns.stats.p95), 1)
      )

    ~H"""
    <details
      id="cap-wait"
      class="inspect-wait"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary>
        <span>Idade do pendente mais antigo</span>
        <strong id="cap-oldest-age">
          <small :if={@oldest_id}>{State.label(@oldest_id)} ·</small>
          {if @stats.oldest, do: age_label(@age), else: "Sem pendências"}
        </strong>
      </summary>
      <div class="wait-distribution">
        <p :if={@stats.completed > 0} class="wait-count">
          Espera {if @stats.completed == 1,
            do: "do ID concluído",
            else: "dos #{@stats.completed} IDs concluídos"} nesta janela
        </p>
        <dl :if={@stats.completed > 0}>
          <div :for={{label, value} <- [{"P50", @stats.p50}, {"P95", @stats.p95}]}>
            <dt>{label}</dt>
            <dd>
              <span aria-hidden="true" class="wait-track">
                <i style={"width: #{100 * seconds(value) / @scale}%"} />
              </span>
              <strong data-wait={label}>{age_label(value)}</strong>
            </dd>
          </div>
        </dl>
        <p :if={@stats.completed == 0} class="wait-count">Nenhum ID concluído nesta janela.</p>
        <p>
          A idade vai da publicação ao fim da janela. Ler no mesmo segundo conta 0 s. {order_label(
            @strategy
          )}
        </p>
        <p :if={@stats.completed > 0}>
          P50 é a mediana. P95 cobre pelo menos 95% dos IDs concluídos na janela.
        </p>
        <p :if={Enum.any?([@age, @stats.p50, @stats.p95], &limited?/1)} class="wait-limit">
          A origem da medição conservou até 64 intervalos de carga, roteamento e disponibilidade.
          O sinal ≥ indica a menor espera comprovada para uma publicação anterior ao histórico.
        </p>
      </div>
    </details>
    """
  end

  defp seconds({_, n}), do: n
  defp seconds(_), do: 0
  defp age_label({:exact, n}), do: "#{n} s"
  defp age_label({:at_least, n}), do: "≥ #{n} s"
  defp age_label(:unobserved), do: "Sem histórico"

  defp limited?({:at_least, _}), do: true
  defp limited?(:unobserved), do: true
  defp limited?(_), do: false

  defp order_label(:queue), do: "Neste ensaio, a fila atende na ordem de admissão."
  defp order_label(:partitioned), do: "A leitura segue os offsets de cada partição."
  defp order_label(:fanout), do: "O ID termina quando todos os destinos inscritos o processam."

  attr :incoming, :list, required: true
  attr :completed, :list, required: true
  attr :second, :integer, required: true

  attr :capacity, :integer, required: true

  defp rates(assigns) do
    size = min(length(assigns.incoming), length(assigns.completed))
    samples = Enum.zip(Enum.take(assigns.incoming, -size), Enum.take(assigns.completed, -size))
    highest = Enum.reduce(samples, assigns.capacity, fn {a, b}, top -> max(top, max(a, b)) end)
    peak = axis_limit(highest)

    points =
      samples
      |> Enum.with_index()
      |> Enum.map(fn {{entered, done}, i} ->
        %{
          x: if(size == 1, do: 292, else: 8 + 284 * i / (size - 1)),
          top: 92 - 84 * entered / peak,
          y: 92 - 84 * done / peak,
          second: assigns.second - size + 1 + i,
          entered: entered,
          done: done
        }
      end)

    assigns =
      assign(assigns,
        points: points,
        bar_width: min(16, div(200, max(1, size))),
        line: Enum.map_join(points, " ", &"#{&1.x},#{&1.y}"),
        peak: peak,
        reference_y: 92 - 84 * assigns.capacity / peak,
        start_second: max(0, assigns.second - max(size - 1, 0))
      )

    ~H"""
    <figure
      class="inspect-plot"
      aria-label={"Publicações e conclusões entre #{@start_second} e #{@second} segundos simulados. Escala de 0 a #{@peak} IDs por segundo. Teto atual de #{@capacity} IDs por segundo."}
    >
      <figcaption>
        <span>Ritmo de entrega <small>IDs/s</small></span>
        <span class="inspect-limit-key">Teto atual <b>{@capacity}/s</b></span>
      </figcaption>
      <div class="inspect-chart">
        <div class="inspect-y-axis" aria-hidden="true">
          <span>{@peak}</span><span>{div(@peak, 2)}</span><span>0</span>
        </div>
        <svg
          class="inspect-series"
          viewBox="0 0 300 100"
          preserveAspectRatio="none"
          aria-hidden="true"
        >
          <path
            class="inspect-grid"
            d="M0 8H300 M0 50H300 M0 92H300"
            vector-effect="non-scaling-stroke"
          />
          <rect
            :for={pt <- @points}
            class="inspect-bar"
            x={pt.x - @bar_width / 2}
            y={pt.top}
            width={@bar_width}
            height={92 - pt.top}
          />
          <path
            class="inspect-limit"
            d={"M0 #{@reference_y}H300"}
            vector-effect="non-scaling-stroke"
          />
          <polyline class="inspect-line" points={@line} vector-effect="non-scaling-stroke" />
          <path
            :for={pt <- @points}
            d={"M#{pt.x} #{pt.y}h0.01"}
            class="inspect-dot"
            vector-effect="non-scaling-stroke"
          />
          <rect
            :for={pt <- @points}
            class="inspect-hit"
            x={pt.x - @bar_width / 2}
            y="0"
            width={@bar_width}
            height="100"
          >
            <title>t + {pt.second} s · {pt.entered} publicados · {pt.done} concluídos</title>
          </rect>
        </svg>
        <div class="inspect-time-axis">
          <span>{if @start_second < @second, do: "t + #{@start_second} s"}</span>
          <span>t + {@second} s</span>
        </div>
      </div>
    </figure>
    <details
      :if={@points != []}
      class="inspect-samples"
      phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
    >
      <summary>Amostras por segundo</summary>
      <div class="inspect-scroll" role="region" tabindex="0" aria-label="Amostras recentes">
        <table>
          <thead>
            <tr>
              <th>Segundo</th><th>Publicados</th><th>Concluídos</th>
            </tr>
          </thead>
          <tbody>
            <tr :for={pt <- Enum.reverse(@points)}>
              <th scope="row">{pt.second}</th><td>{pt.entered}</td><td>{pt.done}</td>
            </tr>
          </tbody>
        </table>
      </div>
    </details>
    """
  end

  # Rounded, even limits keep the midpoint integral. A group has at most
  # four readers at 100 IDs/s each in this experiment.
  defp axis_limit(highest),
    do: Enum.find([2, 4, 8, 10, 20, 40, 50, 100, 200, 400], &(&1 >= highest)) || highest

  defp drain_label({:seconds, 0}), do: "Sem pendências"
  defp drain_label({:seconds, n}), do: "#{n} s virtuais"
  defp drain_label({:at_least, n}), do: "Pelo menos #{n} s com a banda atual"
  defp drain_label(:leaderless), do: "Pendente em partição sem líder"
  defp drain_label(:blocked), do: "Sem capacidade de leitura"
  defp drain_label(:discarded), do: "Buffer descartado no corte"

  defp balance_label(_, 0), do: "Aguardando a primeira janela"
  defp balance_label(%{lost: n}, _) when n > 0, do: "Houve perda de IDs"
  defp balance_label(%{delta: n}, _) when n > 0, do: "A espera cresceu"
  defp balance_label(%{delta: n}, _) when n < 0, do: "O saldo diminuiu"
  defp balance_label(%{backlog: 0}, _), do: "Nenhum ID ficou pendente"
  defp balance_label(_, _), do: "O saldo ficou estável"
end
