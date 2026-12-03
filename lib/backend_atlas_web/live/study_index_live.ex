defmodule BackendAtlasWeb.StudyIndexLive do
  @moduledoc "Entrada para os laboratórios de consumo contínuo."
  use BackendAtlasWeb, :live_view
  import BackendAtlasWeb.LabIcons
  alias BackendAtlasWeb.Studio

  @impl true
  def mount(params, %{"studies" => profiles}, socket) do
    suffix =
      case params do
        %{"run" => run} when is_binary(run) -> "?" <> URI.encode_query(%{"run" => run})
        _ -> ""
      end

    workers = Application.fetch_env!(:backend_atlas, :ingestion_workers)

    links =
      for profile <- profiles,
          study = profile.details(),
          url =
            if(workers == [] or study.consumer in workers,
              do: study.path,
              else: study.external_url
            ),
          is_binary(url) do
        %{
          title: study.title,
          icon: study.icon,
          description: study.description,
          url: url <> suffix
        }
      end

    {:ok, assign(socket, links: links, page_title: "Broadway labs · Backend Atlas")}
  end

  @impl true
  def render(assigns) do
    ~H"""
    <div class="studio">
      <a href="#workspace" class="skip-link">Skip to integrations</a>
      <Studio.bar tab={:brokers} />
      <main id="workspace" class="studio-main public-main" tabindex="-1">
        <header class="public-header">
          <a class="public-back" href="/">← Messaging labs</a>
          <h1>Broadway integrations</h1>
          <p>
            Choose a local broker to publish a reservation, inspect a committed batch and read the consumer that processed it.
          </p>
        </header>
        <nav class="atlas-directory study-directory" aria-label="Broadway integrations">
          <a :for={study <- @links} href={study.url} aria-label={"Open " <> study.title <> " lab"}>
            <.icon name={study.icon} size={28} />
            <h2>{study.title}</h2>
            <p>{study.description}</p>
            <span>Open lab <.icon name={:arrow} size={16} /></span>
          </a>
        </nav>
        <section class="atlas-manual" aria-labelledby="manual-title">
          <div>
            <h2 id="manual-title">Manual delivery bench</h2>
            <p>Receive one message at a time and decide when to acknowledge or commit it.</p>
          </div>
          <a class="public-back" href="/labs/mensageria/brokers">Open manual bench
          <.icon name={:arrow} size={16} /></a>
        </section>
      </main>
    </div>
    """
  end
end
