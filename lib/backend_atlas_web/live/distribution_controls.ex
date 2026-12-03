defmodule BackendAtlasWeb.DistributionControls do
  @moduledoc "Configuração de serviço, grupos e publicação de registros."
  use Phoenix.Component
  import BackendAtlasWeb.LabIcons

  attr :state, :map, required: true
  attr :profiles, :list, required: true
  attr :can_share, :boolean, required: true
  attr :scope, :atom, required: true
  attr :running, :boolean, required: true
  attr :key_input, :string, required: true
  attr :key_error, :boolean, required: true

  def controls(assigns) do
    ~H"""
    <section
      class={[
        "dist-config",
        @state.profile == :kafka && "with-partitions",
        @scope == :source && "following-source"
      ]}
      aria-label="Configuração da distribuição"
    >
      <form class="dist-service" phx-change="service">
        <label class="control-label" for="dist-profile">Serviço</label>
        <span class="select-wrap"><select id="dist-profile" name="profile">
          <option :for={p <- @profiles} value={p.id} selected={p.id == @state.profile}>
            {p.name}
          </option>
        </select><.icon name={:chevron} size={15} /></span>
      </form>
      <div class="dist-mode">
        <span class="control-label" id="mode-label">Consumidores</span>
        <div class="mode-switch" role="group" aria-labelledby="mode-label">
          <button
            type="button"
            id="dist-independent"
            phx-click="topology"
            phx-value-mode="independent"
            aria-pressed={to_string(@state.mode == :independent)}
          >{independent_label(@state.profile)}</button>
          <button
            type="button"
            id="dist-shared"
            phx-click="topology"
            phx-value-mode="shared"
            disabled={!@can_share}
            aria-pressed={to_string(@state.mode == :shared)}
          >{shared_label(@state.profile)}</button>
        </div>
      </div>
      <div :if={@state.profile == :kafka} class="kafka-size">
        <span id="kafka-partition-label" class="control-label">Partições</span>
        <div class="mode-switch" role="group" aria-labelledby="kafka-partition-label">
          <button
            :for={n <- 1..3}
            type="button"
            id={"kafka-size-#{n}"}
            phx-click="partitions"
            phx-value-count={n}
            aria-pressed={to_string(@state.partition_count == n)}
            aria-label={"#{n} #{if n == 1, do: "partição", else: "partições"}"}
          >
            {n}
          </button>
        </div>
      </div>
      <form
        :if={@scope == :sample and @state.profile == :kafka}
        id="kafka-key-form"
        class="kafka-key-form"
        phx-submit="publish_key"
      >
        <label for="kafka-key" class="control-label">Chave do registro</label>
        <input
          id="kafka-key"
          name="key"
          type="text"
          required
          maxlength="48"
          value={@key_input}
          aria-invalid={to_string(@key_error)}
          aria-describedby={if @key_error, do: "kafka-key-error"}
        />
        <small :if={@key_error} id="kafka-key-error" role="alert">Use uma chave de 1 a 48 caracteres.</small>
      </form>
      <.publish_controls :if={@scope == :sample} state={@state} kafka={@state.profile == :kafka} />
      <div class="dist-scope-switch">
        <button
          :if={@scope == :source}
          id="dist-manual"
          type="button"
          class="inline-link"
          phx-click="scope"
          phx-value-scope="sample"
          disabled={@running}
        >Abrir ensaio manual</button>
        <small :if={@scope == :source and @running}>Disponível em pausa</small>
        <button
          :if={@scope == :sample}
          id="dist-follow"
          type="button"
          class="inline-link"
          phx-click="scope"
          phx-value-scope="source"
        ><.icon name={:arrow} size={14} /> Voltar à fonte</button>
      </div>
      <p :if={!@can_share} class="dist-limit">
        {if @state.profile == :redis,
          do: "Cada assinante deste canal recebe seu próprio push.",
          else:
            "Cada observador mantém seu próprio cursor. Repartir o trabalho exigiria coordenação da aplicação."}
      </p>
    </section>
    """
  end

  defp independent_label(:rabbitmq), do: "Duas filas"
  defp independent_label(:kafka), do: "Grupos independentes"
  defp independent_label(_), do: "Assinaturas independentes"
  defp shared_label(:rabbitmq), do: "Uma fila · dois consumidores"
  defp shared_label(:kafka), do: "Mesmo grupo clássico"
  defp shared_label(_), do: "Trabalho compartilhado"

  defp publish_controls(assigns) do
    ~H"""
    <div class="dist-controls">
      <button
        type={if @kafka, do: "submit", else: "button"}
        form={if @kafka, do: "kafka-key-form"}
        id="dist-publish"
        phx-click={unless @kafka, do: "publish"}
        phx-value-count={unless @kafka, do: "1"}
        class="btn action-key"
      ><.icon name={:arrow} size={17} />Publicar</button>
      <button
        type="button"
        id="dist-batch"
        phx-click="publish"
        phx-value-count="4"
        class="btn"
        title={if @kafka, do: "Publicar conta-40, conta-44, conta-46 e conta-40"}
      >Lote de 4</button>
      <button
        type="button"
        id="dist-clear"
        phx-click="clear"
        class="tool-btn"
        title="Limpar o ensaio manual"
        aria-label="Limpar o ensaio manual"
        disabled={@state.published == 0}
      ><.icon name={:reset} size={16} /></button>
    </div>
    """
  end
end
