defmodule BackendAtlasWeb.ObservatoryControls do
  @moduledoc false
  use Phoenix.Component
  import BackendAtlasWeb.LabIcons

  attr :v, :map, required: true
  attr :running, :boolean, required: true
  attr :settings, :boolean, required: true
  attr :error, :string, default: nil

  def controls(assigns) do
    ~H"""
    <section class="ob-console" aria-label="Controles da inspeção de falhas">
      <div class="ob-console-main">
        <div class="ob-control-group ob-run">
          <dl class="ob-meter" aria-label="Contadores da inspeção de falhas">
            <div>
              <dt>Fase da inspeção</dt><dd id="ob-tick">{@v.tick}</dd>
            </div>
            <div>
              <dt>IDs admitidos</dt><dd id="ob-published">{@v.published}</dd>
            </div>
          </dl>
        </div>
        <div class="ob-control-group ob-actions">
          <button
            id="ob-step"
            class="ob-text-button"
            phx-click="step"
            disabled={@running}
            title={
              if @running,
                do: "Pause o tráfego para avançar uma fase sem produzir",
                else: "Avançar os handlers sem produzir IDs"
            }
          >
            <.icon name={:next} size={15} /><span>Avançar fase</span>
          </button>
        </div>
        <div class="ob-control-group ob-sampling">
          <form phx-change="capacity:configure" class="ob-select">
            <label for="ob-workers">Leitores</label>
            <select name="workers" id="ob-workers">
              <option :for={n <- 1..4} value={n} selected={@v.workers == n}>{n}</option>
            </select>
          </form>
        </div>
        <div class="ob-control-group ob-tools">
          <button
            id="ob-faults"
            title="Alternar falha de processamento, corte da conexão e atraso por retransmissão no enlace dos leitores"
            type="button"
            class="ob-fault-switch"
            phx-click="faults"
            role="switch"
            aria-checked={to_string(@v.faults)}
          >
            <span class="ob-toggle" aria-hidden="true"></span>Falhas aleatórias
          </button>
          <button
            id="ob-settings"
            phx-click="settings"
            class="ob-config"
            aria-expanded={to_string(@settings)}
            aria-controls={@settings && "ob-settings-panel"}
          >
            <.icon name={:sliders} size={16} />Ajustes
          </button>
        </div>
      </div>
      <div :if={@settings} id="ob-settings-panel" class="ob-settings-panel">
        <form class="ob-config-field" phx-change="configure">
          <label for="ob-seed">Semente das falhas</label>
          <input
            id="ob-seed"
            name="seed"
            type="number"
            value={@v.seed}
            min="1"
            max="999999"
            phx-debounce="blur"
            required
          />
          <small>A mesma semente e os mesmos comandos reproduzem falhas e cortes. Janelas com retransmissão neste ensaio: {@v.retransmissions}.</small>
        </form>
        <form class="ob-config-field" phx-change="capacity:configure">
          <label for="ob-partitions">Partições Kafka</label>
          <select id="ob-partitions" name="partitions">
            <option :for={n <- 1..6} value={n} selected={@v.partitions == n}>{n}</option>
          </select>
          <small>Alterar a topologia reinicia a inspeção de falhas.</small>
        </form>
        <div class="ob-reset">
          <button id="ob-reset" type="button" class="btn" phx-click="reset"><.icon
            name={:reset}
            size={14}
          />Zerar inspeção</button>
        </div>
        <p :if={@error} class="ob-config-error" role="alert">{@error}</p>
      </div>
      <div class="ob-experiments" role="group" aria-label="Intervenções na entrega">
        <span class="ob-experiment-label">Intervenções</span>
        <button
          id="ob-link"
          data-cut={to_string(!@v.online)}
          phx-click="capacity:link"
        >
          <.icon name={if @v.online, do: :offline, else: :consumer} size={14} />{if @v.online,
            do: "Cortar conexão",
            else: "Reconectar leitores"}
        </button>
        <button
          id="ob-poison"
          phx-click="command"
          phx-value-action="arm_poison"
          aria-pressed={to_string(@v.poison_next)}
          title="Marcar e rastrear o próximo ID admitido como incompatível até corrigir o handler. Clique novamente para cancelar."
        ><.icon name={:packet} size={14} />{if @v.poison_next,
          do: "Próximo ID marcado",
          else: "Envenenar próximo ID"}</button>
        <button
          id="ob-repair"
          disabled={!@v.poisoned}
          phx-click="command"
          phx-value-action="repair"
          title="Corrigir o handler para mensagens venenosas já publicadas"
        ><.icon name={:check} size={14} />Corrigir handler</button>
        <button
          id="ob-redrive"
          phx-click="command"
          phx-value-action="redrive"
          disabled={!Enum.any?(@v.rows, &(&1.dlq != []))}
        ><.icon name={:undo} size={14} />Reenviar isoladas</button>
      </div>
    </section>
    """
  end
end
