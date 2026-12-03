defmodule BackendAtlas.Capacity.RabbitLab.Publisher do
  @moduledoc """
  Uma perda de confirmação por vez permite observar dois envelopes reais com
  a mesma chave. Cada marcador percorre os mesmos lotes dos consumidores.
  Os totais permanecem quando o observador arma a próxima perda.
  """

  alias BackendAtlas.Capacity.RabbitLab.Trace

  defstruct phase: :idle,
            id: nil,
            original: nil,
            copy: nil,
            effected: false,
            lost_confirms: 0,
            republished: 0

  def available?(%{phase: :idle}), do: true
  def available?(%{phase: :retried} = p), do: terminal?(p.original) and terminal?(p.copy)
  def available?(_), do: false

  defp terminal?(%{place: place}), do: place in [:complete, :lost]

  def arm(p) do
    if available?(p) do
      %__MODULE__{phase: :armed, lost_confirms: p.lost_confirms, republished: p.republished}
    else
      p
    end
  end

  def commit(%{phase: :armed} = p, waiting, prior, last, time) when waiting > 0 do
    id = last - waiting + 1
    original = Trace.envelope(id, prior + 1, time, :confirm_lost)

    {%{p | phase: :uncertain, id: id, original: original, lost_confirms: p.lost_confirms + 1},
     waiting}
  end

  def commit(%{phase: :uncertain} = p, waiting, prior, _, time) do
    copy = Trace.envelope(p.id, prior + waiting + 1, time, :publisher_retry)
    {%{p | phase: :retried, copy: copy, republished: p.republished + 1}, waiting + 1}
  end

  def commit(p, waiting, _, _, _), do: {p, waiting}

  def move(p, fun) do
    %{p | original: change(p.original, fun), copy: change(p.copy, fun)}
  end

  defp change(nil, _), do: nil
  defp change(mark, fun), do: fun.(mark)

  def effects(p, id, batch, prior_acks, state) do
    order =
      [original: p.original, copy: p.copy]
      |> Enum.filter(fn {_, mark} -> in_batch?(mark, id, batch) end)
      |> Enum.sort_by(fn {_, mark} -> Trace.order(mark, batch) end)

    {forced, effected} =
      Enum.reduce(order, {[], p.effected}, fn {which, mark}, {forced, seen} ->
        forced = if seen and mark.cohort != :effected, do: [which | forced], else: forced
        {forced, true}
      end)

    apply_work = fn which, mark ->
      change(
        mark,
        &Trace.process(&1, batch, prior_acks, id, state, state.second, which in forced)
      )
    end

    next = %{
      p
      | original: apply_work.(:original, p.original),
        copy: apply_work.(:copy, p.copy),
        effected: effected
    }

    {next, length(forced), :original in forced}
  end

  defp in_batch?(%{place: {:buffer, id}} = t, id, batch),
    do: t.rank <= Map.fetch!(batch, t.cohort)

  defp in_batch?(_, _, _), do: false

  def previously_effected_in_buffer(%{effected: true} = p, id) do
    Enum.count([p.original, p.copy], fn
      %{place: {:buffer, ^id}, cohort: cohort} -> cohort != :effected
      _ -> false
    end)
  end

  def previously_effected_in_buffer(_, _), do: 0
end
