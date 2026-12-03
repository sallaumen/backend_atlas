defmodule BackendAtlas.Capacity.RabbitLab.Trace do
  @moduledoc """
  Acompanha a posição exata de um ID dentro de sua coorte compacta. Movimentos
  removem um prefixo de cada coorte. Isso permite rastrear o registro sem
  guardar os milhares de outros IDs que podem ocupar a mesma fila.
  """

  @tail 9
  defstruct id: nil, delivery: nil, place: :next, cohort: :fresh, rank: 0, events: [], omitted: 0

  def envelope(id, rank, time, kind) do
    %__MODULE__{id: id, rank: rank, place: :ready} |> log(time, kind)
  end

  def offer(%{place: :next} = t, first, n, waiting, time) when n > 0 do
    %{t | id: first, place: :publisher, rank: waiting + 1} |> log(time, :offer)
  end

  def offer(t, _, _, _, _), do: t

  def admit(%{place: :publisher} = t, ready, time) do
    %{t | place: :ready, rank: t.rank + ready.fresh} |> log(time, :confirm_publish)
  end

  def admit(t, _, _), do: t

  def deliver(t, batch, prior, id, mode, time, session \\ nil)

  def deliver(%{place: :ready} = t, batch, prior, id, mode, time, session) do
    move(t, batch, fn ->
      step = if t.cohort == :fresh, do: :deliver, else: :redeliver
      delivery = if session, do: %{epoch: session.epoch, tag: session.last + order(t, batch)}

      t =
        Map.put(
          %{t | place: {:buffer, id}, rank: t.rank + Map.fetch!(prior, t.cohort)},
          :delivery,
          delivery
        )

      t = log(t, time, step, id)
      if mode == :auto, do: log(t, time, :auto_settled, id), else: t
    end)
  end

  def deliver(t, _, _, _, _, _, _), do: t

  def process(t, batch, prior_acks, id, opts, time, forced \\ false)

  def process(%{place: {:buffer, id}} = t, batch, prior_acks, id, opts, time, forced) do
    move(t, batch, fn ->
      step = effect_step(if(forced, do: :effected, else: t.cohort), opts.idempotent)
      rank = prior_acks + order(t, batch)
      place = if opts.mode == :manual, do: {:ack, id}, else: :complete
      %{t | place: place, rank: rank} |> log(time, step, id)
    end)
  end

  def process(t, _, _, _, _, _, _), do: t

  def order(t, batch), do: prefix(t.cohort, batch) + t.rank

  defp effect_step(:effected, true), do: :suppressed
  defp effect_step(:effected, false), do: :duplicate
  defp effect_step(_, _), do: :effect
  defp prefix(:effected, _), do: 0
  defp prefix(:retry, b), do: b.effected
  defp prefix(:fresh, b), do: b.effected + b.retry

  defp move(t, batch, on_match) do
    taken = Map.fetch!(batch, t.cohort)
    if t.rank <= taken, do: on_match.(), else: %{t | rank: t.rank - taken}
  end

  def close(%{place: {:buffer, id}} = t, id, :auto, _, _, time),
    do: %{t | place: :lost} |> log(time, :lost, id)

  def close(%{place: {stage, id}} = t, id, :manual, ready, inbox, time) do
    {cohort, rank} = requeued(stage, t, inbox)

    %{t | place: :ready, cohort: cohort, rank: rank + Map.fetch!(ready, cohort)}
    |> log(time, :returned, id)
  end

  def close(t, _, _, _, _, _), do: t

  defp requeued(:ack, t, inbox), do: {:effected, inbox.effected + t.rank}
  defp requeued(:buffer, %{cohort: :fresh} = t, inbox), do: {:retry, inbox.retry + t.rank}
  defp requeued(:buffer, t, _), do: {t.cohort, t.rank}

  def ack(%{place: {:ack, id}} = t, id, time),
    do: %{t | place: :complete} |> log(time, :basic_ack, id)

  def ack(t, _, _), do: t

  defp log(t, time, kind, reader \\ nil) do
    events =
      t.events ++
        [
          %{
            time: time,
            kind: kind,
            reader: reader,
            delivery: if(reader, do: Map.get(t, :delivery))
          }
        ]

    if length(events) > @tail + 1 do
      %{t | events: [hd(events) | Enum.take(events, -@tail)], omitted: t.omitted + 1}
    else
      %{t | events: events}
    end
  end
end
