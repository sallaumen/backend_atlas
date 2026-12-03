defmodule BackendAtlasWeb.ObservatoryQuarantine do
  @moduledoc "Cópias isoladas em uma fila e reenvio individual da geração observada."
  use Phoenix.Component
  alias Phoenix.LiveView.JS

  attr :service, :atom, required: true
  attr :items, :list, required: true

  def panel(assigns) do
    ~H"""
    <section class="ob-quarantine-panel" aria-labelledby={"ob-quarantine-#{@service}"}>
      <div class="ob-quarantine-head">
        <h3 id={"ob-quarantine-#{@service}"} tabindex="-1">
          {if @service == :sqs, do: "DLQ da fila SQS", else: "Fila ligada ao DLX"}
        </h3>
        <span>{length(@items)} {if length(@items) == 1, do: "cópia isolada", else: "cópias isoladas"}</span>
      </div>
      <%= if @items != [] do %>
        <ul class="ob-quarantine-items ob-dlq-list" aria-label="Envelopes em quarentena">
          <li :for={item <- @items} id={"ob-isolated-#{@service}-#{item.id}-#{item.generation}"}>
            <div>
              <strong>{item.label}</strong><span>{if item.poison,
                do: "Incompatível",
                else: "Sem incompatibilidade"}</span>
            </div>
            <p>
              {item.tries} {plural(item.tries, "recepção", "recepções")} · {item.failures} {plural(
                item.failures,
                "falha do handler",
                "falhas do handler"
              )} · {item.generation - 1} {plural(
                item.generation - 1,
                "reenvio prévio",
                "reenvios prévios"
              )}
            </p>
            <button
              type="button"
              aria-label={"Reenviar #{item.label} desta fila"}
              phx-click={JS.push("redrive_one") |> JS.focus(to: "#ob-quarantine-#{@service}")}
              phx-value-service={@service}
              phx-value-id={item.id}
              phx-value-generation={item.generation}
            >Reenviar</button>
          </li>
        </ul>
        <p class="ob-quarantine-foot">
          {if @service == :sqs,
            do: "O reenvio cria outro envelope com o mesmo ID de negócio.",
            else: "O reenvio republica na origem e confirma a cópia na fila de falhas."}
        </p>
      <% end %>
    </section>
    """
  end

  defp plural(1, singular, _multiple), do: singular
  defp plural(_n, _singular, multiple), do: multiple
end
