defmodule BackendAtlasWeb.MeterFrames do
  @moduledoc "Amostras por janela, escala comum e exportação local das leituras medidas."
  use Phoenix.Component
  alias BackendAtlas.Capacity.ProtocolSample
  import BackendAtlasWeb.LabIcons

  attr :service, :atom, required: true
  attr :results, :list, required: true

  def frames(assigns) do
    col = primary(assigns.service)

    results =
      Enum.filter(assigns.results, fn r -> length(Map.get(r, :frames, [])) == r.windows end)

    max_value = results |> Enum.map(&elem(&1.peak, col)) |> Enum.max(fn -> 0 end)

    assigns =
      assign(assigns,
        measured: results,
        col: col,
        label: Enum.at(ProtocolSample.labels(assigns.service), col),
        max_value: max_value,
        download: if(results != [], do: uri(assigns.service, results))
      )

    ~H"""
    <div :if={@measured != []} class="meter-frames">
      <header>
        <div><strong>{@label} por segundo</strong><span>Escala comum · 0 a {@max_value}</span></div>
        <a
          id={"meter-csv-#{@service}"}
          download={"backend-atlas-#{@service}-t#{List.last(@measured).last}.csv"}
          href={@download}
        >
          <.icon name={:download} size={15} /> Baixar CSV
        </a>
      </header>
      <div :for={r <- @measured} class="meter-frame-row">
        <span>t+{r.start + 1}–{r.last} s</span>
        <ol aria-label={"#{@label}, uma coluna por segundo"}>
          <li
            :for={f <- r.frames}
            data-configuration-changed={to_string(f.changed)}
            title={"t+#{f.second} s · #{elem(f.counts,@col)} · #{if f.changed, do: "configuração alterada", else: "configuração mantida"}"}
          >
            <b>{elem(f.counts, @col)}</b>
            <i aria-hidden="true" style={"height: #{height(elem(f.counts,@col),@max_value)}%"}></i>
            <small :if={f.changed} aria-label="Configuração alterada nesta janela">◆</small>
          </li>
        </ol>
      </div>
      <p :if={Enum.any?(@measured, &(&1.changes > 0))}>
        ◆ A configuração mudou desde a janela anterior.
      </p>
    </div>
    """
  end

  def csv(service, results) do
    labels = ProtocolSample.labels(service)

    header =
      ["servico", "inicio_medicao", "fim_medicao", "segundo_virtual" | labels] ++
        ["configuracao_alterada"]

    rows =
      for r <- results, frame <- r.frames do
        [service, r.start, r.last, frame.second | Tuple.to_list(frame.counts)] ++
          [if(frame.changed, do: "sim", else: "não")]
      end

    "\uFEFF" <> Enum.map_join([header | rows], "\r\n", &Enum.join(&1, ";")) <> "\r\n"
  end

  defp uri(service, results),
    do: "data:text/csv;charset=utf-8;base64," <> Base.encode64(csv(service, results))

  defp primary(:mongo), do: 0
  defp primary(:sqs), do: 2
  defp primary(_), do: 1
  defp height(_, 0), do: 0
  defp height(n, peak), do: Float.round(100 * n / peak, 2)
end
