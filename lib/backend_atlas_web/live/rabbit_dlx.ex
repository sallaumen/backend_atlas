defmodule BackendAtlasWeb.RabbitDlx do
  @moduledoc "Dois caminhos observados na transferência de uma rejeição para o destino do DLX."
  use Phoenix.Component
  alias BackendAtlas.Messaging.State

  attr :state, :map, required: true
  attr :available, :boolean, required: true
  attr :target, :any, required: true

  def panel(assigns) do
    ~H"""
    <div id="rb-dlx" class="rd-study">
      <header class="rb-title">
        <div>
          <p>RabbitMQ · dead lettering</p>
          <h2 id="rb-title">Quando a fila de falhas cai</h2>
          <p>
            Dois caminhos para a mesma rejeição. Acompanhe onde o ID fica enquanto o destino está fora.
          </p>
        </div>
        <span class="rb-health" id="rd-observed">{@state.observed} IDs observados</span>
      </header>
      <div class="rd-controls">
        <form phx-change="dlx_destination" phx-target={@target}>
          <label for="rd-destination">Destino das transferências</label>
          <select id="rd-destination" name="status">
            <option value="available" selected={@state.destination == :available}>
              Ligado e com binding
            </option>
            <option value="unavailable" selected={@state.destination == :unavailable}>
              Fila de destino sem quórum
            </option>
            <option value="unbound" selected={@state.destination == :unbound}>
              Exchange sem binding
            </option>
          </select>
        </form>
        <button
          id="rd-confirm"
          type="button"
          phx-click="dlx_confirm"
          phx-target={@target}
          disabled={@state.arm_confirm}
        >
          {if @state.arm_confirm,
            do: "Corte de confirm armado",
            else: "Perder o próximo confirm interno"}
        </button>
      </div>
      <p :if={!@available} class="rd-unavailable">
        A origem também perdeu a maioria. A amostragem e as transferências aguardam a recuperação.
      </p>
      <div class="rd-compare">
        <section aria-labelledby="rd-default-title">
          <header>
            <code>at-most-once</code><h3 id="rd-default-title">A origem libera no envio</h3>
          </header>
          <dl>
            <div>
              <dt>Na fila de falhas</dt><dd id="rd-default-copies">
                {@state.default_copies}<small>cópias</small>
              </dd>
            </div>
            <div>
              <dt>Perdidos no caminho</dt><dd id="rd-lost">
                {@state.default_lost}<small>IDs</small>
              </dd>
            </div>
          </dl>
          <p>
            {if @state.last_loss,
              do: "#{State.label(@state.last_loss)} foi descartado na transferência.",
              else: "Ainda não houve descarte na transferência."}
          </p>
        </section>
        <section aria-labelledby="rd-safe-title">
          <header>
            <code>at-least-once</code><h3 id="rd-safe-title">A origem aguarda o confirm</h3>
          </header>
          <dl>
            <div>
              <dt>Na fila de falhas</dt><dd id="rd-safe-copies">
                {@state.safe_copies}<small>cópias</small>
              </dd>
            </div>
            <div>
              <dt>Retidos na origem</dt><dd id="rd-pending">{@state.pending}<small>IDs</small></dd>
            </div>
          </dl>
          <p id="rd-evidence">
            {cond do
              @state.uncertain ->
                "#{State.label(@state.uncertain)} chegou ao destino. O confirm dessa transferência se perdeu."

              @state.first_pending ->
                "#{State.label(@state.first_pending)} é o mais antigo aguardando nova tentativa."

              @state.last_repeat ->
                "#{State.label(@state.last_repeat)} chegou outra vez ao destino."

              true ->
                "O consumidor interno retira o ID da origem depois da confirmação do destino."
            end}
          </p>
        </section>
      </div>
      <div class="rd-footer">
        <span>Último ID rejeitado
        <strong>{if @state.latest, do: State.label(@state.latest), else: "—"}</strong></span>
        <span>IDs confirmados no caminho protegido
        <strong id="rd-confirmed">{@state.confirmed}</strong></span>
        <span>Cópias extras nesse destino <strong id="rd-duplicates">{@state.duplicates}</strong></span>
      </div>
      <details
        id="rd-method"
        class="kf-policy"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>O que foi configurado nas duas filas</summary>
        <p>
          Duas filas quorum independentes usam um destino cada. O consumidor da sonda rejeita com
          <code>requeue=false</code>
          o primeiro ID de cada janela com tráfego, leitores disponíveis e maioria na origem. Os contadores se referem a essa amostra. O destino representa uma fila durável que acumula as cópias recebidas.
        </p>
        <p>
          O DLX encaminha a rejeição pelo binding. No caminho padrão a origem solta sua cópia ao republicar. O caminho protegido combina <code>dead-letter-strategy=at-least-once</code>,
          <code>overflow=reject-publish</code>
          e DLX configurado. O consumidor interno espera o publisher confirm antes de remover a rejeição da origem.
        </p>
        <p>
          A bancada tenta novamente a cada segundo virtual com maioria na origem e transfere todas as pendências quando o destino volta. O RabbitMQ real tem intervalo de retry e prefetch próprios. O corte armado perde a resposta de um único envio já gravado pelo destino.
        </p>
        <p>
          <a href="https://www.rabbitmq.com/docs/quorum-queues#dead-lettering">Configuração e garantias em quorum queues</a>
          · <a href="https://www.rabbitmq.com/docs/dlx#safety">Segurança do DLX</a>
        </p>
      </details>
    </div>
    """
  end
end
