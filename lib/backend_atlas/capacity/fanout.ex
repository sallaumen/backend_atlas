defmodule BackendAtlas.Capacity.Fanout do
  @moduledoc """
  Cada assinatura tem um cursor FIFO e uma cota própria. O leitor 1 permanece
  inscrito desde o começo; por isso seu saldo cobre o saldo das inscrições
  posteriores, que recebem apenas os IDs publicados após sua criação.
  """
  alias BackendAtlas.Capacity.Measurement

  defstruct pending: [], discarded: {0, 0}, retired_copies: 0, measurement: %Measurement{}

  def new(workers), do: %__MODULE__{pending: List.duplicate(0, workers)}

  def resize(state, count) do
    {keep, retired} = Enum.split(state.pending, count)
    pending = keep ++ List.duplicate(0, count - length(keep))
    %{state | pending: pending, retired_copies: state.retired_copies + Enum.sum(retired)}
  end

  def discard(state) do
    {lost_ids, lost_copies} = state.discarded
    discarded = {lost_ids + hd(state.pending), lost_copies + Enum.sum(state.pending)}
    %{state | pending: List.duplicate(0, length(state.pending)), discarded: discarded}
  end

  def step(state, count, rate, receiving?) do
    arrived = Enum.map(state.pending, &(&1 + count))
    state = %{state | pending: arrived}
    state = if receiving?, do: state, else: discard(state)
    {lost_ids, lost_copies} = state.discarded
    processed = Enum.map(state.pending, &min(&1, rate))
    pending = Enum.zip_with(state.pending, processed, &-/2)

    measurement =
      Measurement.record(state.measurement, %{
        consumed: hd(processed),
        copies: Enum.sum(processed),
        backlog: hd(pending),
        copies_pending: Enum.sum(pending),
        lost: lost_ids,
        lost_copies: lost_copies
      })

    %{state | pending: pending, discarded: {0, 0}, measurement: measurement}
  end
end
