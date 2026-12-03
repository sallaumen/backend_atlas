defmodule BackendAtlas.Capacity.RedisLab do
  @moduledoc """
  Assinaturas exatas e por padrão em um único servidor Redis Pub/Sub.
  O saldo de notificações pendentes é memória da aplicação cliente, modelada
  por contadores. Encerrar a conexão descarta esse saldo nesta experiência.
  """
  alias BackendAtlas.Capacity.RedisLab.OutputBuffer

  defstruct output: %OutputBuffer{},
            second: 0,
            start: 0,
            published: 0,
            online: true,
            clients: %{},
            retired: %{},
            recent: []

  def new(room) do
    %__MODULE__{
      second: room.second,
      start: room.second,
      published: room.published,
      online: room.online
    }
    |> resize(room.workers)
  end

  def advance(lab, room) do
    closing = lab.online and !room.online
    connected = if closing, do: drop_buffers(lab.clients), else: lab.clients
    lab = if closing, do: Map.put(lab, :output, OutputBuffer.disconnect(output(lab))), else: lab
    lab = resize(%{lab | clients: connected, online: room.online}, room.workers)

    if room.second == lab.second do
      lab
    else
      n = max(0, room.published - lab.published)
      paid = div(room.published + 1, 2) - div(lab.published + 1, 2)

      updated =
        Map.new(lab.clients, fn {id, client} ->
          {id, tick(client, n, paid, room)}
        end)

      recent = if n == 0, do: lab.recent, else: samples(lab, updated, room)

      %{lab | second: room.second, published: room.published, clients: updated, recent: recent}
      |> Map.put(:output, OutputBuffer.advance(output(lab), n, room))
    end
  end

  def command(lab, {:mode, id, mode})
      when is_map_key(lab.clients, id) and mode in [:exact, :pattern, :both],
      do: update_in(lab.clients[id], &%{&1 | mode: mode})

  def command(lab, {:connected, id, online})
      when is_map_key(lab.clients, id) and is_boolean(online) do
    update_in(lab.clients[id], fn client ->
      next = if online, do: client, else: drop_buffer(client)
      %{next | connected: online}
    end)
  end

  def command(lab, {:socket_rate, rate}) when rate in [:unlimited, 0, 2, 4, 8, 16, 32],
    do: Map.put(lab, :output, OutputBuffer.configure(output(lab), rate))

  def command(lab, :socket_reconnect),
    do: Map.put(lab, :output, OutputBuffer.reconnect(output(lab)))

  def command(lab, _), do: lab

  def output(lab), do: Map.get(lab, :output) || %OutputBuffer{}

  def channel(id) when rem(id, 2) == 1, do: "pedido.pago"
  def channel(_id), do: "pedido.cancelado"

  defp resize(%{clients: clients, retired: _} = lab, count) when map_size(clients) == count,
    do: lab

  defp resize(lab, count) do
    ids = Enum.to_list(1..count)
    {present, removed} = Map.split(lab.clients, ids)
    retired = Map.merge(Map.get(lab, :retired, %{}), drop_buffers(removed))
    {returning, off_roster} = Map.split(retired, ids)

    clients =
      Map.new(ids, fn id ->
        client = present[id] || activate(Map.get(returning, id), id)
        {id, client}
      end)

    Map.merge(lab, %{clients: clients, retired: off_roster})
  end

  defp activate(nil, id) do
    %{
      mode: if(id == 1, do: :exact, else: :pattern),
      generation: 1,
      connected: true,
      messages: 0,
      patterns: 0,
      handled: 0,
      pending: 0,
      missed: 0,
      discarded: 0,
      overlaps: 0,
      last_received: 0,
      last_handled: 0
    }
  end

  defp activate(retired, _id) do
    Map.merge(retired, %{
      generation: Map.get(retired, :generation, 1) + 1,
      connected: true,
      last_received: 0,
      last_handled: 0
    })
  end

  defp tick(client, n, paid, room) do
    {direct, pattern} = matches(client.mode, n, paid)
    incoming = direct + pattern

    if room.online and client.connected do
      work = min(client.pending + incoming, room.consumer_rate)

      %{
        client
        | messages: client.messages + direct,
          patterns: client.patterns + pattern,
          handled: client.handled + work,
          pending: client.pending + incoming - work,
          overlaps: client.overlaps + min(direct, pattern),
          last_received: incoming,
          last_handled: work
      }
    else
      %{client | missed: client.missed + max(direct, pattern), last_received: 0, last_handled: 0}
    end
  end

  defp matches(:exact, _n, paid), do: {paid, 0}
  defp matches(:pattern, n, _paid), do: {0, n}
  defp matches(:both, n, paid), do: {paid, n}

  defp drop_buffers(clients),
    do: Map.new(clients, fn {id, client} -> {id, drop_buffer(client)} end)

  defp drop_buffer(client),
    do: %{client | discarded: client.discarded + client.pending, pending: 0}

  # Keep a concrete, representative publication, including the actual subscribed
  # clients and notification types at that instant. Later controls can't rewrite it.
  defp samples(lab, updated, room) do
    first = lab.published + 1
    last = min(first + 1, room.published)

    generations = Map.new(updated, fn {id, c} -> {id, Map.get(c, :generation, 1)} end)

    new =
      for id <- last..first//-1 do
        paid = if rem(id, 2) == 1, do: 1, else: 0

        clients =
          Enum.sort_by(updated, &elem(&1, 0))
          |> Enum.map(fn {reader, client} ->
            {direct, pattern} = matches(client.mode, 1, paid)
            {reader, client.connected and room.online, direct, pattern}
          end)

        %{id: id, second: room.second, clients: clients, generations: generations}
      end

    Enum.take(new ++ lab.recent, 8)
  end
end
