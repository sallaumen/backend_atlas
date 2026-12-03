defmodule BackendAtlas.Capacity.RabbitLab do
  @moduledoc """
  Bancada determinística de uma fila quorum AMQP 0-9-1 com três réplicas.
  Recebe o relógio e as contagens do produtor da sala. Um consumidor ocupa
  um canal. O handler executa a cota da sala por janela e o ACK manual pode
  fechar o lote na janela seguinte. O produtor local retém ofertas sem maioria.
  """

  alias BackendAtlas.Capacity.RabbitLab.{
    Copies,
    DeadLetterPath,
    DeliveryTags,
    Publisher,
    QueuePair,
    ReaderCapacity,
    Trace
  }

  @counts %{
    offered: 0,
    admitted: 0,
    delivered: 0,
    redelivered: 0,
    effects: 0,
    duplicates: 0,
    suppressed: 0,
    manual_acks: 0,
    auto_settled: 0,
    lost: 0,
    lost_without_effect: 0
  }
  @limits [1, 2, 4, 8, 16, 32]

  defstruct run_id: nil,
            second: 0,
            since: 0,
            source_published: 0,
            ready: %Copies{},
            publisher_wait: 0,
            readers: %{},
            next_reader: 1,
            online: true,
            rate: 0,
            mode: :manual,
            prefetch: 4,
            hold: false,
            idempotent: false,
            replicas: MapSet.new([1, 2, 3]),
            totals: @counts,
            window: @counts,
            notice: nil,
            availability: nil,
            section: "channels",
            tags: %{},
            dlx: %DeadLetterPath{},
            publisher: %Publisher{},
            trace: %Trace{}

  @type t :: %__MODULE__{}
  def prefetch_limits, do: @limits
  def majority?(state), do: MapSet.size(state.replicas) >= 2

  @spec new(map()) :: t()
  def new(room) do
    %__MODULE__{
      run_id: room[:run_id],
      since: room.second,
      second: room.second,
      source_published: room.published,
      availability: QueuePair.new(room.second, room.published, MapSet.new(1..3))
    }
    |> match_room(room)
  end

  @spec advance(t(), map()) :: t()
  def advance(state, room) do
    cond do
      room[:run_id] != state.run_id or room.second < state.second or
          room.published < state.source_published ->
        new(room)

      room.second == state.second ->
        match_room(state, room)

      true ->
        offered = room.published - state.source_published

        state
        |> match_room(room)
        |> sample_availability(offered)
        |> sample_dlx(room, offered)
        |> Map.merge(%{second: room.second, source_published: room.published, window: @counts})
        |> publish(offered)
        |> settle()
        |> dispatch()
        |> process()
    end
  end

  @spec command(t(), term()) :: t()
  def command(state, {:prefetch, n}) when n in @limits, do: %{state | prefetch: n}

  def command(state, {:reader_rate, id, value})
      when is_map_key(state.readers, id) and (value == :global or value in 0..100) do
    override = if value == :global, do: nil, else: value
    put_reader(state, id, Map.put(state.readers[id], :rate_override, override))
  end

  def command(%{mode: mode} = state, {:mode, mode}), do: state

  def command(state, {:mode, mode}) when mode in [:manual, :auto] do
    state = Enum.reduce(Map.keys(state.readers), state, &empty_reader(&2, &1))
    DeliveryTags.sync(%{state | mode: mode, notice: {:mode, mode}}, true)
  end

  def command(state, {:section, section}) when section in ["channels", "queues", "dlx"],
    do: Map.put(state, :section, section)

  def command(state, {:dlx_destination, status})
      when status in [:available, :unavailable, :unbound],
      do: Map.put(state, :dlx, DeadLetterPath.destination(dlx(state), status))

  def command(state, :dlx_lose_confirm), do: Map.put(state, :dlx, DeadLetterPath.arm(dlx(state)))

  def command(state, :hold) when state.mode == :manual, do: %{state | hold: !state.hold}

  def command(state, :lose_confirm),
    do: Map.put(state, :publisher, Publisher.arm(publisher(state)))

  def command(state, :track), do: Map.put(state, :trace, %Trace{})
  def command(state, :idempotent), do: %{state | idempotent: !state.idempotent}

  def command(state, {:replica, id}) when id in 1..3 do
    replicas =
      if MapSet.member?(state.replicas, id),
        do: MapSet.delete(state.replicas, id),
        else: MapSet.put(state.replicas, id)

    state
    |> Map.put(:availability, QueuePair.set_nodes(availability(state), replicas))
    |> Map.merge(%{replicas: replicas, notice: {:replicas, MapSet.size(replicas)}})
  end

  def command(state, {:connection, id, online})
      when is_map_key(state.readers, id) and is_boolean(online) do
    if state.readers[id].connected == online, do: state, else: command(state, {:connection, id})
  end

  def command(state, {:connection, id}) when is_map_key(state.readers, id) do
    reader = Map.fetch!(state.readers, id)
    count = Copies.count(reader.inbox) + reader.ack
    state = empty_reader(state, id)

    state
    |> put_in([Access.key(:readers), id, :connected], !reader.connected)
    |> Map.put(:notice, {:connection, id, !reader.connected, count, state.mode})
    |> DeliveryTags.sync()
  end

  def command(state, _), do: state

  def dlx(state), do: Map.get(state, :dlx) || %DeadLetterPath{}

  defp sample_dlx(state, room, offered) do
    sample =
      if offered > 0 and ReaderCapacity.available_budget(state) > 0,
        do: room.published - offered + 1

    Map.put(state, :dlx, DeadLetterPath.advance(dlx(state), sample, majority?(state)))
  end

  defp availability(state) do
    Map.get(state, :availability) ||
      QueuePair.new(state.second, state.source_published, state.replicas)
  end

  defp sample_availability(state, offered) do
    budget = ReaderCapacity.available_budget(state)
    Map.put(state, :availability, QueuePair.advance(availability(state), offered, budget))
  end

  defp match_room(state, room) do
    n = room.workers
    offline = state.online and !room.online

    state =
      Enum.reduce(state.readers, state, fn {id, _}, s ->
        cond do
          id > n ->
            s = empty_reader(s, id)
            %{s | readers: Map.delete(s.readers, id)}

          offline ->
            empty_reader(s, id)

          true ->
            s
        end
      end)

    readers = Enum.reduce(1..n, state.readers, &Map.put_new(&2, &1, blank_reader()))

    %{state | readers: readers, rate: room.consumer_rate, online: room.online}
    |> DeliveryTags.sync()
  end

  defp blank_reader,
    do: %{inbox: %Copies{}, ack: 0, connected: true, worked: 0, rate_override: nil}

  defp empty_reader(state, id) do
    reader = Map.fetch!(state.readers, id)
    known = Publisher.previously_effected_in_buffer(publisher(state), id)

    state =
      trace(state, &Trace.close(&1, id, state.mode, state.ready, reader.inbox, state.second))

    state = put_reader(state, id, %{reader | inbox: %Copies{}, ack: 0})

    case state.mode do
      :manual ->
        %{state | ready: Copies.merge(state.ready, Copies.returned(reader.inbox, reader.ack))}

      :auto ->
        state
        |> add(:lost, Copies.count(reader.inbox))
        |> add(:lost_without_effect, reader.inbox.fresh + reader.inbox.retry - known)
    end
  end

  defp publish(state, offered) do
    waiting = state.publisher_wait + offered
    first = state.source_published - offered + 1

    state =
      state
      |> add(:offered, offered)
      |> trace(&Trace.offer(&1, first, offered, state.publisher_wait, state.second))

    if majority?(state) do
      state = trace(state, &Trace.admit(&1, state.ready, state.second))

      {p, committed} =
        Publisher.commit(
          publisher(state),
          waiting,
          state.ready.fresh,
          state.source_published,
          state.second
        )

      %{state | publisher_wait: 0, ready: Copies.merge(state.ready, %Copies{fresh: committed})}
      |> Map.put(:publisher, p)
      |> add(:admitted, committed)
    else
      %{state | publisher_wait: waiting}
    end
  end

  defp settle(%{mode: :manual, hold: false} = state) do
    if majority?(state) do
      Enum.reduce(state.readers, state, fn {id, reader}, s ->
        s
        |> trace(&Trace.ack(&1, id, s.second))
        |> put_reader(id, %{reader | ack: 0})
        |> add(:manual_acks, reader.ack)
      end)
    else
      state
    end
  end

  defp settle(state), do: state

  defp dispatch(%{online: false} = state), do: state

  defp dispatch(state) do
    count = Copies.count(state.ready)

    if count > 0 and majority?(state) do
      state.readers
      |> Enum.sort_by(fn {id, _} ->
        Integer.mod(id - state.next_reader, map_size(state.readers))
      end)
      |> Enum.map(fn {id, reader} -> {id, credit(state, reader, count)} end)
      |> distribute(state)
    else
      state
    end
  end

  defp credit(_, %{connected: false}, _), do: 0
  defp credit(%{mode: :auto}, _, available), do: available

  defp credit(state, reader, _),
    do: max(0, state.prefetch - Copies.count(reader.inbox) - reader.ack)

  defp distribute(slots, state) do
    available = Copies.count(state.ready)
    eligible = Enum.reject(slots, fn {_, limit} -> limit == 0 end)

    if eligible == [] or available == 0 do
      state
    else
      n = length(eligible)

      {remaining, state} =
        eligible
        |> Enum.with_index()
        |> Enum.map_reduce(state, fn {{id, limit}, i}, s ->
          share = share_for(available, n, i)
          grant = min(share, limit)
          {{id, limit - grant}, deliver(s, id, grant)}
        end)

      distribute(remaining, state)
    end
  end

  defp share_for(available, readers, position) do
    div(available, readers) + if(position < rem(available, readers), do: 1, else: 0)
  end

  defp deliver(state, _, 0), do: state

  defp deliver(state, id, grant) do
    {batch, ready} = Copies.take(state.ready, grant)
    {session, state} = DeliveryTags.reserve(state, id, grant)
    reader = Map.fetch!(state.readers, id)

    state = %{state | ready: ready, next_reader: rem(id, map_size(state.readers)) + 1}
    state = if state.mode == :auto, do: add(state, :auto_settled, grant), else: state

    state
    |> trace(&Trace.deliver(&1, batch, reader.inbox, id, state.mode, state.second, session))
    |> put_reader(id, %{reader | inbox: Copies.merge(reader.inbox, batch)})
    |> add(:delivered, grant)
    |> add(:redelivered, batch.retry + batch.effected)
  end

  defp process(state) do
    Enum.reduce(state.readers, state, fn {id, reader}, s -> work(s, id, reader) end)
  end

  defp work(state, id, reader) do
    {batch, rest} = Copies.take(reader.inbox, ReaderCapacity.rate(reader, state.rate))

    {p, extra, original_repeat?} =
      Publisher.effects(publisher(state), id, batch, reader.ack, state)

    repeated = batch.effected + extra
    worked = Copies.count(batch)
    suppressed = if state.idempotent, do: repeated, else: 0
    ack = if state.mode == :manual, do: reader.ack + worked, else: 0
    mark = Map.get(state, :trace, %Trace{})
    forced = original_repeat? and mark.id == p.id

    state
    |> Map.put(:trace, Trace.process(mark, batch, reader.ack, id, state, state.second, forced))
    |> Map.put(:publisher, p)
    |> put_reader(id, %{reader | inbox: rest, ack: ack, worked: worked})
    |> add(:effects, worked - suppressed)
    |> add(:duplicates, repeated - suppressed)
    |> add(:suppressed, suppressed)
  end

  defp publisher(state), do: Map.get(state, :publisher, %Publisher{})

  defp trace(state, change) do
    state
    |> Map.put(:trace, change.(Map.get(state, :trace, %Trace{})))
    |> Map.put(:publisher, Publisher.move(publisher(state), change))
  end

  defp put_reader(state, id, value), do: %{state | readers: Map.put(state.readers, id, value)}
  defp add(state, _, 0), do: state

  defp add(state, key, amount) do
    %{
      state
      | totals: Map.update!(state.totals, key, &(&1 + amount)),
        window: Map.update!(state.window, key, &(&1 + amount))
    }
  end

  @spec view(t()) :: map()
  def view(state) do
    readers = ReaderCapacity.read(state, majority?(state))
    ready = Copies.count(state.ready)

    %{
      availability: availability(state),
      trace: Map.get(state, :trace, %Trace{}),
      publisher: publisher(state),
      publisher_acks: state.totals.admitted - publisher(state).lost_confirms,
      ready: ready,
      readers: readers,
      imbalance: ReaderCapacity.imbalance(state, readers, ready),
      worker_ceiling: Enum.sum_by(readers, & &1.ceiling),
      worker_measured: state.window.effects + state.window.suppressed,
      unacked: Enum.sum_by(readers, & &1.unacked),
      buffered: Enum.sum_by(readers, & &1.buffered),
      after_effect: Enum.sum_by(readers, & &1.after_effect),
      majority: majority?(state),
      replica_count: MapSet.size(state.replicas)
    }
  end
end
