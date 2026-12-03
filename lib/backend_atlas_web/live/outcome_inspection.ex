defmodule BackendAtlasWeb.OutcomeInspection do
  @moduledoc "Primeiro comando registrado com resultados diferentes para o mesmo ID."
  use Phoenix.Component
  alias BackendAtlas.Lab.OutcomeDifference
  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LabIcons

  @criteria [
    result: "Resultado do ID",
    deliveries: "Tentativas de entrega",
    effects: "Efeitos no destino",
    missed: "Perda do caminho",
    isolated: "Isolamento na DLQ"
  ]

  def metric(value),
    do: Enum.find_value(@criteria, :result, fn {key, _} -> to_string(key) == value && key end)

  attr :v, :map, required: true
  attr :metric, :atom, required: true

  def proof(assigns) do
    found = OutcomeDifference.for_metric(assigns.v[:differences] || %{}, assigns.metric)
    assigns = assign(assigns, criteria: @criteria, found: found)

    ~H"""
    <section id="ab-outcome" class="ab-outcome" aria-labelledby="ab-outcome-title">
      <header>
        <h2 id="ab-outcome-title">Primeira divergência</h2>
        <form phx-change="outcome_metric">
          <label for="ab-outcome-metric">Comparar</label>
          <select id="ab-outcome-metric" name="metric">
            <option :for={{key, label} <- @criteria} value={key} selected={key == @metric}>
              {label}
            </option>
          </select>
        </form>
      </header>
      <%= if @found do %>
        <div class="ab-proof" id="ab-outcome-proof">
          <div class="ab-proof-summary">
            <strong>{State.label(@found.id)} · {metric_name(@found.metric)}</strong>
            <span>Ação {@found.position} · {@found.label}</span>
          </div>
          <dl class="ab-proof-values" aria-label="Resultado do ID nesta ação">
            <div :for={{side, amount} <- [{"A", @found.left}, {"B", @found.right}]}>
              <dt>{side}</dt>
              <dd>{amount(@found.metric, amount)}</dd>
            </div>
          </dl>
          <button type="button" class="ab-proof-link" id="ab-revisit" phx-click="inspect_difference">
            Ver ação {@found.position} <.icon name={:right} size={14} />
          </button>
        </div>
      <% else %>
        <p class="ab-proof-empty">{empty(@metric, @v.total)}</p>
      <% end %>
    </section>
    """
  end

  defp metric_name(metric), do: Keyword.fetch!(@criteria, metric)

  defp amount(:missed, 0), do: "Sem perda"
  defp amount(:missed, 1), do: "Sem caminho"
  defp amount(:isolated, 0), do: "Fora da DLQ"
  defp amount(:isolated, 1), do: "Na DLQ"
  defp amount(:effects, 1), do: "1 efeito"
  defp amount(:effects, n), do: "#{n} efeitos"
  defp amount(:deliveries, 1), do: "1 entrega"
  defp amount(:deliveries, n), do: "#{n} entregas"

  defp empty(_, 0), do: "A primeira ação do roteiro inicia a comparação."

  defp empty(:result, n),
    do: "Perdas, isolamento e efeitos coincidem #{actions(n)}."

  defp empty(metric, n),
    do: "Os lados coincidem em #{String.downcase(metric_name(metric))} #{actions(n)}."

  defp actions(1), do: "na ação registrada"
  defp actions(n), do: "nas #{n} ações registradas"
end
