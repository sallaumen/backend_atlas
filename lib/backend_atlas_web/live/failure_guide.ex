defmodule BackendAtlasWeb.FailureGuide do
  @moduledoc false
  use Phoenix.LiveComponent

  alias BackendAtlas.Lab.{Catalog, FailureGuide}
  import BackendAtlasWeb.LabIcons

  @glyphs %{
    sqs: :queue,
    rabbitmq: :exchange,
    kafka: :partition,
    mongo: :database,
    redis: :channel
  }

  @impl true
  def mount(socket) do
    entries = FailureGuide.entries()
    {:ok, assign(socket, entries: entries, selected: hd(entries), glyphs: @glyphs)}
  end

  @impl true
  def handle_event("select", %{"service" => id}, socket) do
    selected =
      Enum.find(socket.assigns.entries, socket.assigns.selected, &(to_string(&1.id) == id))

    {:noreply, assign(socket, selected: selected)}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <section id="failure-guide" class="failure-guide" aria-labelledby="failure-title">
      <header class="sheet-header">
        <h2 id="failure-title">Destino após uma falha</h2>
        <a class="handbook-link" href="/caderno.html"><.icon name={:book} size={17} />
        Caderno de projeto <.icon name={:right} size={15} /></a>
      </header>
      <div class="failure-layout">
        <table>
          <thead>
            <tr>
              <th scope="col">Serviço</th><th scope="col">Destino no ensaio</th>
            </tr>
          </thead>
          <tbody>
            <tr :for={entry <- @entries} data-selected={to_string(entry.id == @selected.id)}>
              <th scope="row">
                <button
                  type="button"
                  class="guide-pick"
                  id={"guide-pick-#{entry.id}"}
                  phx-click="select"
                  phx-target={@myself}
                  phx-value-service={entry.id}
                  aria-pressed={to_string(entry.id == @selected.id)}
                  aria-describedby={"guide-destination-#{entry.id}"}
                  aria-label={"Consultar #{Catalog.profile(entry.id).name}"}
                >
                  <span class="guide-symbol" aria-hidden="true"><.icon
                    name={@glyphs[entry.id]}
                    size={21}
                  /></span>
                  <span>{Catalog.profile(entry.id).short}</span>
                </button>
              </th>
              <td>
                <span class="route-name" id={"guide-destination-#{entry.id}"}>{entry.destination}</span>
                <div :if={entry.id == @selected.id} class="responsive-evidence">
                  <.evidence entry={entry} />
                </div>
                <details
                  id={"guide-sources-#{entry.id}"}
                  class="failure-sources"
                  phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
                >
                  <summary aria-label={"Fontes oficiais de #{Catalog.profile(entry.id).short}"}>
                    Fontes oficiais
                  </summary>
                  <div>
                    <a
                      :for={{label, uri} <- entry.sources}
                      href={uri}
                      target="_blank"
                      rel="noopener noreferrer"
                    >
                      {label}<.icon name={:external} size={12} />
                    </a>
                  </div>
                </details>
              </td>
            </tr>
          </tbody>
        </table>
        <aside
          id="guide-proof"
          class="guide-evidence"
          aria-live="polite"
          aria-atomic="true"
          aria-label="Recuperação do serviço selecionado"
        >
          <div id={"guide-entry-#{@selected.id}"} class="guide-entry">
            <div class="guide-entry-title">
              <.icon name={@glyphs[@selected.id]} size={28} />
              <span>{Catalog.profile(@selected.id).name}</span>
            </div>
            <h3>{@selected.destination}</h3>
            <.evidence entry={@selected} />
          </div>
        </aside>
      </div>
      <BackendAtlasWeb.StudyRecipe.options profile={@selected.id} />
      <details
        id="guide-sns-boundary"
        class="delivery-boundary"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>O SNS falhou ao entregar à fila. Qual DLQ eu consulto?</summary>
        <p>
          A DLQ de uma assinatura SNS recebe falhas de entrega ao endpoint segundo a política dessa assinatura. Na mesa, o SNS já entregou à fila de origem. Uma falha posterior do consumidor segue a política do SQS.
        </p>
      </details>
      <a
        class="guide-experiment"
        href={BackendAtlasWeb.ExperimentLink.path(:before_ack, :rabbitmq, :kafka)}
        target="_blank"
        rel="noopener"
        id="guide-rabbit-kafka"
      >
        <span><strong>RabbitMQ × Kafka</strong> · Queda após o efeito</span>
        <span>Iniciar em nova aba <.icon name={:external} size={16} /></span>
      </a>
    </section>
    """
  end

  attr :entry, :map, required: true

  defp evidence(assigns) do
    ~H"""
    <p>{@entry.evidence}</p>
    <h4>Como recuperar</h4>
    <p>{@entry.recovery}</p>
    """
  end
end
