defmodule BackendAtlasWeb.RabbitReaders do
  @moduledoc "Crédito, cota e trabalho observado por canal RabbitMQ."
  use Phoenix.Component

  alias BackendAtlas.Capacity.RabbitLab.ReaderCapacity
  alias BackendAtlas.Capacity.Recipes
  alias BackendAtlasWeb.StudyRecipe

  attr :reading, :map, required: true
  attr :lab, :map, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    assigns =
      assign(assigns,
        exercise: Recipes.fetch!(:slow_reader),
        contrast: ReaderCapacity.credit_contrast(assigns.reading.readers)
      )

    ~H"""
    <section class="rb-workers" aria-labelledby="rb-workers-title">
      <header>
        <h3 id="rb-workers-title">Consumidores</h3>
        <span class="rb-rate-total"><b id="rb-rate-measured">{@reading.worker_measured}/s</b>
        medidos · teto <b id="rb-rate-estimate">{@reading.worker_ceiling}/s</b></span>
      </header>
      <div class="rb-reader-intro">
        <p class="rb-reader-tip" id="rb-rates-note">
          Cota em branco usa a régua geral de {@lab.rate}/s.
        </p>
        <a
          id="rb-slow-exercise"
          href={StudyRecipe.path(@exercise)}
          target="_blank"
          rel="noopener"
          aria-label="Ensaiar um leitor lento, abrir em nova aba"
        >Ensaiar um leitor lento ↗</a>
      </div>
      <div :for={r <- @reading.readers} class="rb-reader rb-reader-rates" id={"rb-reader-#{r.id}"}>
        <div class="rb-reader-name">
          <b>C{r.id}</b><small :if={get_in(Map.get(@lab, :tags, %{}), [r.id, :open])}>{session_label(
            @lab.tags[r.id]
          )}</small><small>{if r.online,
            do: "Conectado",
            else: "Desconectado"}</small>
        </div>
        <form
          id={"rb-rate-form-#{r.id}"}
          class="rb-own-rate"
          phx-change="reader_rate"
          phx-submit="reader_rate"
          phx-target={@target}
        >
          <input type="hidden" name="reader" value={r.id} />
          <label for={"rb-reader-rate-#{r.id}"}>Cota própria</label>
          <div>
            <input
              name="rate"
              id={"rb-reader-rate-#{r.id}"}
              type="number"
              min="0"
              max="100"
              step="1"
              inputmode="numeric"
              placeholder={to_string(@lab.rate)}
              value={r.override}
              phx-debounce="180"
              aria-label={"Cota própria de C#{r.id}, em eventos por segundo"}
              aria-describedby="rb-rates-note"
            /><small>/s</small>
          </div>
        </form>
        <div class="rb-occupancy">
          <span :if={@lab.mode == :manual}><b data-rb-reader="unacked">{r.unacked}</b>
          / {@lab.prefetch} sem ACK</span>
          <span :if={@lab.mode == :auto}>Entrega em no-ack</span>
          <div :if={@lab.mode == :manual} class="rb-credit-strip" aria-hidden="true">
            <i
              class="rb-credit-buffer"
              style={"width:#{r.buffered * 100 / max(r.unacked, @lab.prefetch)}%"}
            />
            <i
              class="rb-credit-effect"
              style={"width:#{r.after_effect * 100 / max(r.unacked, @lab.prefetch)}%"}
            />
          </div>
          <small><b data-rb-reader="buffer">{r.buffered}</b>
          no buffer<span :if={@lab.mode == :manual}> · <b data-rb-reader="after">{r.after_effect}</b>
          após efeito</span></small>
          <small><b data-rb-reader="measured">{r.worked}/s</b>
          medidos · teto <b data-rb-reader="estimate">{r.ceiling}/s</b></small>
          <small :if={@lab.mode == :manual && r.unacked > @lab.prefetch} class="rb-credit-excess">Acima do novo prefetch.</small>
        </div>
        <button
          type="button"
          class="rb-reader-connection"
          id={"rb-connection-#{r.id}"}
          phx-click="connection"
          phx-target={@target}
          phx-value-id={r.id}
          disabled={!@lab.online}
          aria-label={"#{if r.connected, do: "Derrubar", else: "Reconectar"} C#{r.id}"}
        >{if r.connected, do: "Derrubar", else: "Reconectar"}</button>
      </div>
      <div :if={@reading.imbalance} class="rb-stranded" id="rb-reader-skew">
        <strong>Fila sem mensagens prontas</strong>
        <p>
          {channels(@reading.imbalance.buffered, "mantém", "mantêm")} {@reading.imbalance.count} no buffer. {channels(
            @reading.imbalance.spare,
            "tem",
            "têm"
          )} crédito para receber mais.
        </p>
      </div>
      <p :if={@contrast} class="rb-credit-contrast" id="rb-credit-contrast">
        <strong>O mesmo crédito, em etapas diferentes.</strong>
        C{@contrast.waiting} tem {@contrast.count} no buffer. Em C{@contrast.processed}, {@contrast.count} {if @contrast.count ==
                                                                                                                 1,
                                                                                                               do:
                                                                                                                 "já passou",
                                                                                                               else:
                                                                                                                 "já passaram"} pelo handler e {if @contrast.count ==
                                                                                                                                                     1,
                                                                                                                                                   do:
                                                                                                                                                     "aguarda",
                                                                                                                                                   else:
                                                                                                                                                     "aguardam"} o ACK.
      </p>
      <details class="rb-reader-model" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>Como ler o teto e o prefetch</summary>
        <p>
          A medição conta mensagens processadas na última janela de um segundo, incluindo releituras. O teto estima a vazão sustentada com a fila abastecida e o ACK liberando crédito no ciclo seguinte.
        </p>
        <p>
          A cota limita o trabalho do handler por segundo. O prefetch limita quantas entregas o broker admite sem ACK por consumidor. Nesta bancada, o ACK do lote libera crédito no ciclo seguinte: com oferta contínua, o teto manual de cada canal é o menor entre cota e prefetch.
        </p>
        <p>
          Reter o ACK esgota o crédito mesmo com o efeito já aplicado. Baixar o prefetch preserva as entregas em voo.
          <a href={@exercise.source} target="_blank" rel="noreferrer">Prefetch por consumidor no RabbitMQ ↗</a>
        </p>
      </details>
    </section>
    """
  end

  defp channels([id], singular, _plural), do: "C#{id} #{singular}"
  defp channels(ids, _singular, plural), do: Enum.map_join(ids, ", ", &"C#{&1}") <> " " <> plural
  defp session_label(%{epoch: generation, last: 0}), do: "G#{generation} · sem entregas"
  defp session_label(session), do: "G#{session.epoch} · tag #{session.last}"
end
