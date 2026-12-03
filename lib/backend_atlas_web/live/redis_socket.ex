defmodule BackendAtlasWeb.RedisSocket do
  @moduledoc "Separa bytes ainda no servidor do trabalho já recebido pela aplicação."
  use Phoenix.Component
  alias BackendAtlas.Capacity.RedisLab.OutputBuffer
  alias BackendAtlas.Messaging.State

  attr :state, :map, required: true
  attr :global_online, :boolean, required: true
  attr :consumer_rate, :integer, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    ~H"""
    <section id="redis-socket" class="redis-socket" aria-labelledby="redis-socket-title">
      <header>
        <div>
          <h3 id="redis-socket-title">Onde a conexão acumula trabalho?</h3>
          <p>
            Uma conexão de estudo assina <code>pedido.*</code>. O socket lê os bytes e o handler processa o que chegou.
          </p>
        </div>
        <div class="rs-controls">
          <form phx-change="socket_rate" phx-target={@target}>
            <label for="rs-rate">Leitura do socket</label>
            <select id="rs-rate" name="rate">
              <option :for={r <- OutputBuffer.rates()} value={r} selected={@state.rate == r}>
                {label(r)}
              </option>
            </select>
          </form>
          <button
            :if={!@state.open}
            id="rs-reconnect"
            type="button"
            phx-click="socket_reconnect"
            phx-target={@target}
            disabled={!@global_online}
          >Reconectar sonda</button>
        </div>
      </header>
      <dl class="rs-stages">
        <div>
          <dt>Saída no servidor</dt><dd id="rs-server">{@state.server}<small>KiB</small></dd>
          <dd class="rs-hint">
            <span class="rs-gauge" aria-hidden="true"><i style={"width: #{100 * @state.server / OutputBuffer.limit()}%"}></i></span>
            <small>Limite rígido de {OutputBuffer.limit()} KiB</small>
          </dd>
        </div>
        <div>
          <dt>Pelo socket</dt><dd id="rs-transfer">{@state.written}<small>KiB/s</small></dd>
          <dd class="rs-hint">
            <small>{if @state.last_id,
              do: "Última leitura: #{State.label(@state.last_id)}",
              else: "Nenhum ID chegou ao cliente"}</small>
          </dd>
        </div>
        <div>
          <dt>Na aplicação</dt><dd id="rs-client">{@state.client}<small>pendentes</small></dd>
          <dd class="rs-hint">
            <small>{@state.handled} processadas na janela · cota {@consumer_rate}/s</small>
          </dd>
        </div>
      </dl>
      <p id="rs-status" data-failed={to_string(!@state.open)}>
        {cond do
          !@global_online -> "Conexão suspensa pelo controle geral da sala."
          !@state.open -> "O Redis encerrou esta conexão pelo limite de saída."
          true -> "Socket conectado."
        end}
        <span :if={@state.last_trip}>Em t+{@state.last_trip.second} s, {@state.last_trip.discarded} KiB pendentes saíram do buffer ao fechar.<span :if={
          @state.last_trip[:id]
        }> O corte ocorreu em {State.label(@state.last_trip.id)}. As {@state.last_trip.absent} publicações seguintes da janela já encontraram a conexão fechada.</span></span>
      </p>
      <p class="rs-counts">
        <strong>{@state.server_discard}</strong>
        notificações descartadas no servidor · <strong>{@state.missed}</strong>
        publicações durante desconexão · <strong>{@state.processed}</strong>
        processadas
      </p>
      <details class="sl-details" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>O que pode encerrar uma conexão Pub/Sub?</summary>
        <p>
          O Redis limita a memória de saída por conexão. A rede livre pode esvaziar o servidor enquanto um handler lento acumula trabalho no cliente. Depois de um corte pelo servidor, esta aplicação ainda processa a memória que já recebeu. Ao reconectar, ela assina as próximas publicações.
        </p>
        <p>
          Cada notificação ocupa 1 KiB no ensaio. A janela primeiro usa os créditos do socket. Cada notificação restante entra na saída do Redis até atingir o limite didático de 16 KiB. As seguintes já encontram a conexão encerrada. O Redis também permite configurar um limite suave por duração. Na prática os tamanhos de registros, buffers do sistema operacional e o agendamento de I/O mudam o instante do corte.
        </p>
        <p class="sl-sources">
          <a href="https://redis.io/docs/latest/develop/reference/clients/#output-buffer-limits">Limites do buffer de saída do Redis</a>
        </p>
      </details>
    </section>
    """
  end

  defp label(:unlimited), do: "Livre"
  defp label(0), do: "Parada · 0 KiB/s"
  defp label(n), do: "#{n} KiB/s"
end
