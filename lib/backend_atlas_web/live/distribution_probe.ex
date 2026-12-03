defmodule BackendAtlasWeb.DistributionProbe do
  @moduledoc "Mantém o registro da fonte sob inspeção enquanto o histórico recente avança."
  use Phoenix.Component
  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LabIcons

  attr :pinned, :map, default: nil
  attr :error, :string, default: nil
  attr :published, :integer, required: true
  attr :partitions, :list, required: true

  def probe(assigns) do
    ~H"""
    <section id="dist-record-probe" class="dist-probe" aria-label="Acompanhar um registro Kafka">
      <form phx-submit="pin" class="dist-probe-form">
        <label for="dist-pin-id">Acompanhar ID</label>
        <input
          type="text"
          id="dist-pin-id"
          name="record_id"
          placeholder="M001"
          maxlength="30"
          autocomplete="off"
          autocapitalize="characters"
          spellcheck="false"
          aria-describedby={@error && "dist-pin-error"}
          aria-invalid={to_string(!is_nil(@error))}
        />
        <button class="btn" type="submit" disabled={@published == 0}>Localizar</button>
      </form>
      <p :if={@error} id="dist-pin-error" role="alert">{@error}</p>
      <div :if={@pinned} id="dist-pinned-record" class="dist-pinned-record">
        <strong>{State.label(@pinned.id)}</strong>
        <span>Chave <b>{@pinned.key}</b></span>
        <span>Partição <b>P{@pinned.partition}</b></span>
        <span>Offset <b>{@pinned.offset}</b></span>
        <span>Destino <b>{destinations(@partitions, @pinned.partition)}</b></span>
        <button type="button" class="tool-btn" phx-click="unpin">Soltar ID</button>
      </div>
      <span :if={!@pinned and !@error} class="dist-probe-hint">
        <.icon name={:timeline} size={15} /> O registro continua visível depois de sair da tabela.
      </span>
    </section>
    """
  end

  defp destinations(partitions, id) do
    partitions
    |> Enum.at(id)
    |> Map.fetch!(:sides)
    |> Enum.map_join(" + ", &String.upcase(to_string(&1)))
  end
end
