defmodule BackendAtlasWeb.ProtocolMeter do
  @moduledoc "Médias e picos observados ao comparar duas janelas do mesmo protocolo."
  use Phoenix.Component
  import BackendAtlasWeb.Format, only: [decimal: 2]
  alias BackendAtlas.Capacity.{ProtocolSample, StudyMeter}
  alias BackendAtlas.Lab.Catalog
  import BackendAtlasWeb.LabIcons

  attr :service, :atom, required: true
  attr :room, :map, required: true

  def panel(assigns) do
    reading = Map.get(assigns.room[:meters] || %{}, assigns.service, StudyMeter.empty())

    assigns =
      assign(assigns,
        entry: reading,
        labels: ProtocolSample.labels(assigns.service),
        profile: Catalog.profile(assigns.service).short,
        span: StudyMeter.windows(),
        results: Enum.reverse(reading.results)
      )

    ~H"""
    <section
      class="protocol-meter"
      id={"meter-#{@service}"}
      aria-labelledby={"meter-title-#{@service}"}
    >
      <header>
        <div>
          <h3 id={"meter-title-#{@service}"}>Medir {@profile} por {@span} segundos</h3>
          <p>{scope(@service)}</p>
        </div>
        <button
          :if={!@entry.active}
          class="meter-start"
          type="button"
          phx-click="capacity:meter"
          phx-value-service={@service}
          phx-value-action="start"
        >
          <.icon name={:clock} size={16} />{if @results == [],
            do: "Iniciar medição",
            else: "Medir novamente"}
        </button>
        <button
          :if={@entry.active}
          class="meter-cancel"
          type="button"
          phx-click="capacity:meter"
          phx-value-service={@service}
          phx-value-action="cancel"
        >Cancelar medição</button>
      </header>
      <div :if={@entry.active} class="meter-progress">
        <label for={"meter-progress-#{@service}"}>{if @room.running,
          do: "Registrando",
          else: "Pausada com a fonte"} · {@entry.active.windows} de {@span} janelas</label>
        <progress id={"meter-progress-#{@service}"} value={@entry.active.windows} max={@span}></progress>
      </div>
      <div :if={@results != []} class="meter-results">
        <table>
          <caption>Médias observadas por segundo · {@profile}</caption>
          <thead>
            <tr>
              <th scope="col">Período</th><th :for={label <- @labels} scope="col">{label}/s</th>
            </tr>
          </thead>
          <tbody>
            <tr :for={{r, i} <- Enum.with_index(@results)}>
              <th scope="row">
                t+{r.start} a {r.last} s
                <small>{if r.changes == 0, do: "Configuração estável", else: "Configuração variou"}</small>
              </th>
              <td :for={col <- 0..2} data-meter-column={col} data-meter-run={i}>{average(r, col)}</td>
            </tr>
            <tr :if={length(@results) == 2} class="meter-change">
              <th scope="row">Diferença</th>
              <td :for={col <- 0..2}>{delta(@results, col)}</td>
            </tr>
          </tbody>
        </table>
        <BackendAtlasWeb.MeterFrames.frames service={@service} results={@results} />
        <details phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
          <summary>Condições e pico de cada medição</summary>
          <div :for={r <- @results} class="meter-method">
            <b>t+{r.start} a {r.last} s</b>
            <p>{config(@service, r.initial)}</p>
            <p :if={r.changes > 0}>
              A configuração variou em {r.changes} janela(s). No encerramento, {config(
                @service,
                r.latest
              )}
            </p>
            <p>
              Pico em 1 s · {Enum.zip(@labels, Tuple.to_list(r.peak))
              |> Enum.map_join(" · ", fn {label, value} -> "#{label}: #{value}" end)}
            </p>
          </div>
        </details>
      </div>
    </section>
    """
  end

  defp scope(:sqs),
    do: "As médias contam apenas os IDs acompanhados pela sonda e os seus recibos."

  defp scope(:mongo),
    do:
      "A contagem reúne o trabalho dos cursores. Cada cursor pode aplicar um efeito para o mesmo ID."

  defp scope(:redis),
    do:
      "A contagem reúne os assinantes A1 a A4 que estiverem na bancada. A sonda do socket tem contadores próprios. Um ID pode gerar duas notificações no mesmo assinante."

  defp scope(:rabbitmq),
    do: "Grave duas medições da fila e compare a carga admitida, os efeitos e as reentregas."

  defp scope(:kafka),
    do:
      "Grave um período, altere a configuração e meça novamente para comparar os resultados do grupo."

  defp average(r, i), do: decimal(elem(r.sum, i) / r.windows, 3)

  defp delta([old, new], i) do
    value = elem(new.sum, i) / new.windows - elem(old.sum, i) / old.windows
    if(value > 0, do: "+", else: "") <> decimal(value, 3)
  end

  defp config(:rabbitmq, c) do
    controls =
      Map.get(c, :reader_rates, %{})
      |> Enum.reject(fn {_id, rate} -> is_nil(rate) end)
      |> Enum.sort()
      |> Enum.map_join(" · ", fn {id, rate} -> "C#{id} a #{rate}/s" end)

    [
      "#{c.producer_rate} publicados/s",
      "#{c.workers} leitores · cota geral #{c.consumer_rate}/s",
      controls,
      details(:rabbitmq, c)
    ]
    |> Enum.reject(&(&1 == ""))
    |> Enum.join(" · ")
  end

  defp config(service, c) do
    common = "#{c.producer_rate} publicados/s · #{c.workers} leitores a #{c.consumer_rate}/s"
    common <> " · " <> details(service, c)
  end

  defp details(:kafka, c),
    do:
      "#{c.partitions} partições · #{c.brokers} brokers · RF #{c.replication_factor} · #{if c.fetch_kib == 0, do: "banda livre", else: "#{c.fetch_kib} KiB/s por broker"}"

  defp details(:rabbitmq, c),
    do:
      "prefetch #{c.prefetch} · #{if c.mode == :manual, do: "ACK manual", else: "ACK automático"} · #{MapSet.size(c.replicas)}/3 réplicas"

  defp details(:sqs, c),
    do:
      "visibilidade #{c.visibility} s · handler #{c.work} s · #{c.max_receives} recepções permitidas"

  defp details(:mongo, c),
    do:
      "coleção G#{Map.get(c, :collection_generation, 1)} · janela do oplog com #{c.limit} mudanças"

  defp details(:redis, c),
    do:
      "#{Enum.count(c.subscriptions, fn {_, {on, _}} -> on end)} assinante(s) com vínculo individual ligado"
end
