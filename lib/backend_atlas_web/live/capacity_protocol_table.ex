defmodule BackendAtlasWeb.CapacityProtocolTable do
  @moduledoc "Cinco bancadas de protocolo no mesmo instante e uma linha por serviço."
  use Phoenix.Component
  alias BackendAtlasWeb.CapacityRows

  attr :view, :map, required: true
  attr :profile, :atom, required: true
  attr :history, :atom, required: true
  attr :protocols, :map, required: true

  def table(assigns) do
    ~H"""
    <section
      id="cap-services"
      class="cpt-matrix"
      aria-labelledby="cpt-title"
      phx-hook="ServiceSelection"
    >
      <header class="cap-subheading">
        <h2 id="cpt-title" tabindex="-1">Estado dos protocolos</h2>
        <span class="cpt-time">t+{@view.second} s</span>
      </header>
      <p class="cap-model-scope">
        As cinco bancadas acompanham a mesma fonte. Cada linha identifica o que seu protocolo conta. SQS acompanha uma amostra por vez.
      </p>
      <div class="cpt-tools">
        <.link id="cap-to-reference" tabindex="0" patch={CapacityRows.path(@profile, @history)}>← Comparar capacidade</.link>
        <a class="cap-mobile-chart" href="#cap-inspecao">Gráfico do serviço ↓</a>
      </div>
      <table class="cpt-table" aria-label="Leituras das cinco bancadas de protocolo">
        <thead>
          <tr>
            <th scope="col">Serviço e estado</th><th scope="col" colspan="3">
              Indicadores do protocolo
            </th>
          </tr>
        </thead>
        <tbody>
          <tr
            :for={row <- @view.rows}
            id={"cap-row-#{row.id}"}
            data-selected={to_string(row.id == @profile)}
          >
            <th scope="row">
              <.link
                class="cap-service-choice"
                patch={CapacityRows.path(row.id, @history, :protocols)}
                replace
                aria-current={row.id == @profile && "true"}
                aria-controls="cap-inspecao"
              >{row.name}</.link>
              <span data-level={if @protocols[row.id], do: @protocols[row.id].level, else: :waiting}>
                {if @protocols[row.id], do: @protocols[row.id].status, else: "Conectando a bancada…"}
              </span>
              <small :if={@protocols[row.id]} class="cpt-scope">{@protocols[row.id].scope}</small>
              <small :if={@protocols[row.id] && @protocols[row.id][:note]} class="cpt-warning">{@protocols[
                row.id
              ].note}</small>
            </th>
            <%= if protocol = @protocols[row.id] do %>
              <td :if={protocol.metrics == []} colspan="3">Aguardando o primeiro ID da sonda.</td>
              <td :for={{key, label, value} <- protocol.metrics}>
                <strong data-protocol-metric={key}>{if is_nil(value), do: "—", else: value}</strong>
                <small>{label}</small>
              </td>
            <% else %>
              <td colspan="3">Aguardando a sala</td>
            <% end %>
          </tr>
        </tbody>
      </table>
      <p class="cpt-note">
        Um traço indica que a primeira janela ainda não fechou. Os valores “agora” também respondem a intervenções com o relógio pausado.
      </p>
    </section>
    """
  end
end
