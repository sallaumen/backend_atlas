defmodule BackendAtlasWeb.BenchNavigation do
  @moduledoc "Troca de protocolo e de hipótese dentro da sala de vazão."
  use Phoenix.Component

  alias BackendAtlas.Capacity.Recipes
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlasWeb.{CapacityRows, StudyRecipe}

  attr :service, :atom, required: true
  attr :history, :atom, required: true
  attr :lens, :atom, default: :reference

  def nav(assigns) do
    assigns =
      assign(assigns, profiles: Catalog.profiles(), recipes: Recipes.for_service(assigns.service))

    ~H"""
    <section id="cap-live-bench" class="bn-section" aria-labelledby="bn-title">
      <div class="bn-head">
        <h2 id="bn-title">Bancada ao vivo</h2>
        <a class="bn-back" href="#cap-services">Voltar à matriz ↑</a>
      </div>
      <nav class="bn-services" aria-label="Escolher protocolo na bancada ao vivo">
        <.link
          :for={p <- @profiles}
          id={"bn-#{p.id}"}
          patch={CapacityRows.path(p.id, @history, @lens) <> "#cap-live-bench"}
          aria-current={p.id == @service && "page"}
          replace
        >{p.short}</.link>
      </nav>
      <details
        id={"bn-recipes-#{@service}"}
        class="bn-recipes"
        phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}
      >
        <summary>
          Ensaios de {Catalog.profile(@service).short} <span>· {length(@recipes)}</span>
        </summary>
        <ul>
          <li :for={r <- @recipes}>
            <div>
              <strong>{r.title}</strong><p>{r.question}</p>
            </div>
            <a
              href={StudyRecipe.path(r)}
              target="_blank"
              rel="noopener"
              aria-label={"Abrir ensaio · #{r.title} em nova aba"}
            >Abrir ensaio ↗</a>
          </li>
        </ul>
      </details>
    </section>
    """
  end
end
