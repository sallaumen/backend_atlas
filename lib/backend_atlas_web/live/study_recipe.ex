defmodule BackendAtlasWeb.StudyRecipe do
  @moduledoc "Liga a hipótese de estudo a uma sala preparada com parâmetros reproduzíveis."
  use Phoenix.Component
  alias BackendAtlas.Capacity.Recipes
  import BackendAtlasWeb.LabIcons

  def path(recipe),
    do:
      "/labs/mensageria/capacidade?servico=#{recipe.service}&ensaio=#{recipe.slug}##{recipe.anchor}"

  attr :profile, :atom, required: true
  attr :room, :map, required: true

  def prompt(assigns) do
    recipe = assigns.room[:recipe_id] && Recipes.fetch!(assigns.room.recipe_id)
    assigns = assign(assigns, :recipe, recipe)

    ~H"""
    <aside
      :if={@recipe && @recipe.service == @profile}
      class="recipe-instructions"
      id="study-instructions"
      aria-labelledby="recipe-heading"
    >
      <div>
        <h3 id="recipe-heading">{@recipe.title}</h3><p>{@recipe.observe}</p>
      </div>
      <a href={"##{@recipe.anchor}"}>Ver o experimento <.icon name={:arrow} size={14} /></a>
    </aside>
    """
  end

  attr :profile, :atom, required: true

  def options(assigns) do
    assigns = assign(assigns, :recipes, Recipes.for_service(assigns.profile))

    ~H"""
    <section class="guide-recipes" aria-label="Ensaios ao vivo deste serviço">
      <h3>Experimente na bancada</h3>
      <article :for={recipe <- @recipes} id={"guide-recipe-#{recipe.id}"}>
        <div>
          <h4>{recipe.title}</h4><p>{recipe.question}</p>
        </div>
        <a
          href={path(recipe)}
          target="_blank"
          rel="noopener"
          aria-label={"Abrir ensaio · #{recipe.title} em nova aba"}
        >Abrir ensaio <.icon name={:arrow} size={13} /></a>
      </article>
    </section>
    """
  end
end
