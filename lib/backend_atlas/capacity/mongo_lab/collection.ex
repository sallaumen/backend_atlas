defmodule BackendAtlas.Capacity.MongoLab.Collection do
  @moduledoc """
  Drop, invalidate e recriação de uma coleção sob o mesmo namespace. Cada
  geração guarda o último ID de dados anterior ao drop. A rotação ocorre
  antes da próxima escrita, limitando o diário a um marco por ID da origem.
  O token de invalidate é distinto do token de escrita na mesma fronteira.
  """
  defstruct generation: 1, armed: false, boundaries: %{}, latest: nil

  def current(lab), do: Map.get(lab, :collection, %__MODULE__{})

  def arm(lab) do
    c = current(lab)
    Map.put(lab, :collection, %{c | armed: !c.armed})
  end

  def append(lab, head) do
    c = current(lab)
    c = if c.armed and head > lab.head, do: rotate(c, lab.head), else: c
    floor = head - lab.limit + 1
    remaining = Map.reject(c.boundaries, fn {_generation, after_write} -> after_write < floor end)
    Map.put(lab, :collection, %{c | boundaries: remaining})
  end

  defp rotate(c, after_write) do
    %{
      c
      | generation: c.generation + 1,
        armed: false,
        latest: {c.generation, after_write},
        boundaries: Map.put(c.boundaries, c.generation, after_write)
    }
  end

  def cursor(cursor, generation \\ 1) do
    Map.merge(%{generation: generation, invalidate: nil, attempt: nil}, cursor)
  end

  # Lê somente os dados que precedem o primeiro drop ainda não observado.
  def read_head(lab, cursor) do
    c = current(lab)

    if cursor.generation == c.generation do
      {:ok, lab.head}
    else
      Map.fetch(c.boundaries, cursor.generation)
    end
  end

  def observe(%{status: :live} = cursor, lab) do
    c = current(lab)
    generation = cursor.generation

    case Map.fetch(c.boundaries, generation) do
      {:ok, boundary} when cursor.checkpoint == boundary ->
        %{cursor | status: :invalidated, invalidate: generation, attempt: nil}

      :error when generation < c.generation ->
        %{cursor | status: :lost}

      _ ->
        cursor
    end
  end

  def observe(cursor, _lab), do: cursor

  def retained?(lab, generation), do: Map.has_key?(current(lab).boundaries, generation)

  def reopen(%{invalidate: n} = cursor, lab) when is_integer(n) do
    cond do
      !lab.online -> cursor
      !retained?(lab, n) -> %{cursor | status: :lost, attempt: :expired}
      true -> %{cursor | status: :live, enabled: true, generation: n + 1, attempt: :started}
    end
  end

  def reopen(cursor, _lab), do: cursor

  def token_label(generation),
    do: "I" <> String.pad_leading(Integer.to_string(generation), 3, "0")
end
