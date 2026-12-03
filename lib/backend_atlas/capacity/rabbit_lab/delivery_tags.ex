defmodule BackendAtlas.Capacity.RabbitLab.DeliveryTags do
  @moduledoc """
  Contador monotonamente crescente por abertura de canal. O histórico retém
  apenas a geração e o último número de cada uma das quatro posições possíveis.
  """
  @closed %{open: false, epoch: 0, last: 0}

  def sync(lab, reopen \\ false) do
    prev = Map.get(lab, :tags, %{})
    ids = Enum.uniq(Map.keys(prev) ++ Map.keys(lab.readers))

    next =
      Map.new(ids, fn id ->
        session = Map.get(prev, id, @closed)
        open = lab.online and match?(%{connected: true}, lab.readers[id])

        updated =
          cond do
            open and (reopen or not session.open) ->
              %{open: true, epoch: session.epoch + 1, last: 0}

            open ->
              session

            true ->
              %{session | open: false}
          end

        {id, updated}
      end)

    Map.put(lab, :tags, next)
  end

  def reserve(lab, id, count) do
    lab = if is_map_key(lab, :tags), do: lab, else: sync(lab)
    session = Map.fetch!(lab.tags, id)
    {session, put_in(lab, [Access.key(:tags), id, :last], session.last + count)}
  end
end
