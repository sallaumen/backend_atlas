defmodule BackendAtlas.Ingestion.Sample do
  @moduledoc "Reservation events for the publish, replay, and repair exercises."
  def events(run) do
    order = "pedido-" <> run
    valid = for n <- 1..8, do: envelope("#{run}-#{n}", order, 1)
    valid ++ [hd(valid), envelope("#{run}-invalido", order, 0)]
  end

  def envelope(id, order, units) do
    raw = Jason.encode!(%{v: 1, tipo: "reserva.criada", id: id, pedido: order, unidades: units})
    {id, order, raw}
  end
end
