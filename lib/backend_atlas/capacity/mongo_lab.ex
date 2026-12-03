defmodule BackendAtlas.Capacity.MongoLab do
  @moduledoc """
  Change streams independentes sobre uma coleção. Cada escrita confirmada pela
  maioria gera uma mudança ordenada. Tokens opacos e espaço do oplog são
  representados por posições e uma quantidade limitada de mudanças, respectivamente.

  O handler aplica cada efeito antes de salvar o token da aplicação. Cair entre
  os dois passos permite repetir um efeito ao reabrir o cursor com resumeAfter.
  """
  alias BackendAtlas.Capacity.MongoLab.Collection

  @limits [12, 60, 240]
  @default_limit 240
  @handler_defaults %{deduplicate: false, prevented: 0, pending_key: nil}

  defstruct [
    :run_id,
    :second,
    :head,
    :oldest,
    :online,
    limit: @default_limit,
    cursors: %{},
    collection: %Collection{}
  ]

  def limits, do: @limits

  def new(room) do
    %__MODULE__{
      run_id: room.run_id,
      second: room.second,
      head: room.published,
      oldest: max(1, room.published - @default_limit + 1),
      online: room.online
    }
    |> resize(room.workers)
  end

  def advance(%{run_id: run}, %{run_id: new_run} = room) when run != new_run, do: new(room)
  def advance(%{second: second} = lab, %{second: older}) when older < second, do: lab

  def advance(lab, room) do
    elapsed = room.second - lab.second
    budget = elapsed * Map.get(room, :consumer_rate, Map.get(room, :rate, 0))

    lab =
      %{lab | second: room.second, online: room.online}
      |> resize(room.workers)

    lab = update_cursors(lab, &sync_link(&1, lab))
    cycle(lab, room.published - lab.head, budget)
  end

  # Intercala escritas e leitura dentro do segundo. Um cursor que acompanha a
  # fonte não perde histórico só porque o lote de um segundo excede a janela.
  defp cycle(lab, writes, budget) do
    slots = max(writes, budget)

    Enum.reduce(1..slots//1, lab, fn slot, lab ->
      added = quota(slot, writes, slots)
      lab = insert(lab, added)
      count = quota(slot, budget, slots)
      if count > 0, do: update_cursors(lab, &read(&1, lab, count)), else: lab
    end)
  end

  defp insert(lab, 0), do: lab

  defp insert(lab, count) do
    lab = append(lab, lab.head + count)

    if Collection.current(lab).generation == 1,
      do: lab,
      else: update_cursors(lab, &Collection.observe(&1, lab))
  end

  defp quota(slot, count, slots), do: div(slot * count, slots) - div((slot - 1) * count, slots)

  defp update_cursors(lab, fun) do
    %{lab | cursors: Map.new(lab.cursors, fn {id, cursor} -> {id, fun.(cursor)} end)}
  end

  def command(lab, :recreate), do: Collection.arm(lab)

  def command(lab, {:window, limit}) when limit in @limits,
    do: %{lab | limit: limit} |> append(lab.head)

  def command(lab, {:deduplicate, id, enabled}) when is_boolean(enabled) do
    update_cursor(lab, id, &Map.put(&1, :deduplicate, enabled))
  end

  def command(lab, {action, id}) when action in [:pause, :resume, :fail, :fresh, :start_after] do
    update_cursor(lab, id, &command_cursor(&1, lab, action))
  end

  def command(lab, _), do: lab

  defp update_cursor(lab, id, fun) do
    case Map.fetch(lab.cursors, id) do
      :error ->
        lab

      {:ok, cursor} ->
        put_in(lab.cursors[id], fun.(Collection.cursor(Map.merge(@handler_defaults, cursor))))
    end
  end

  def token_valid?(lab, %{invalidate: n}) when is_integer(n), do: Collection.retained?(lab, n)
  def token_valid?(lab, %{checkpoint: checkpoint}), do: token_valid?(lab, checkpoint)
  def token_valid?(lab, 0), do: lab.oldest == 1
  def token_valid?(lab, checkpoint), do: checkpoint >= lab.oldest && checkpoint <= lab.head

  defp resize(lab, workers) do
    cursors =
      Map.new(1..workers//1, fn id ->
        cursor = Map.get_lazy(lab.cursors, id, fn -> new_cursor(lab) end)
        {id, Collection.cursor(Map.merge(@handler_defaults, cursor))}
      end)

    %{lab | cursors: cursors}
  end

  defp new_cursor(lab) do
    %{
      checkpoint: lab.head,
      generation: Collection.current(lab).generation,
      highest_effect: lab.head,
      effects: 0,
      duplicates: 0,
      skipped: 0,
      status: if(lab.online, do: :live, else: :offline),
      enabled: true,
      fail_next: false,
      last_crash: nil
    }
  end

  # Aumentar a capacidade não restaura operações que já saíram.
  defp append(lab, head) do
    lab = Collection.append(lab, head)
    %{lab | head: head, oldest: max(lab.oldest, head - lab.limit + 1)}
  end

  defp sync_link(%{status: status} = cursor, _lab) when status in [:lost, :invalidated],
    do: cursor

  defp sync_link(cursor, %{online: false}), do: %{cursor | status: :offline}
  defp sync_link(%{enabled: false} = cursor, _lab), do: cursor

  defp sync_link(%{status: :offline, invalidate: n} = cursor, _lab) when is_integer(n),
    do: cursor

  defp sync_link(%{status: :offline} = cursor, lab) do
    if token_valid?(lab, cursor.checkpoint),
      do: %{cursor | status: :live},
      else: %{cursor | status: :lost}
  end

  defp sync_link(cursor, _lab), do: cursor

  defp command_cursor(%{status: status, invalidate: n} = cursor, _lab, :resume)
       when status in [:invalidated, :offline] and is_integer(n),
       do: %{cursor | attempt: :rejected}

  defp command_cursor(%{status: status} = cursor, lab, :start_after)
       when status in [:invalidated, :offline],
       do: Collection.reopen(cursor, lab)

  defp command_cursor(cursor, lab, :resume),
    do: sync_link(%{cursor | enabled: true}, lab)

  defp command_cursor(%{status: :lost} = cursor, lab, :fresh) do
    %{
      cursor
      | checkpoint: lab.head,
        generation: Collection.current(lab).generation,
        invalidate: nil,
        attempt: nil,
        highest_effect: lab.head,
        skipped: cursor.skipped + lab.head - cursor.checkpoint,
        pending_key: nil,
        status: if(lab.online, do: :live, else: :offline),
        enabled: true,
        fail_next: false,
        last_crash: nil
    }
  end

  defp command_cursor(%{status: :live} = cursor, _lab, :fail),
    do: %{cursor | fail_next: !cursor.fail_next}

  defp command_cursor(%{status: status} = cursor, _lab, :pause)
       when status in [:invalidated, :lost],
       do: cursor

  defp command_cursor(cursor, _lab, :pause), do: %{cursor | enabled: false, status: :offline}
  defp command_cursor(cursor, _lab, _), do: cursor

  defp read(%{status: :live} = cursor, lab, budget) when budget > 0 do
    case Collection.read_head(lab, cursor) do
      {:ok, head} ->
        cursor
        |> read_data(lab, min(head, cursor.checkpoint + budget))
        |> Collection.observe(lab)

      :error ->
        %{cursor | status: :lost}
    end
  end

  defp read(cursor, _lab, _budget), do: cursor

  defp read_data(cursor, lab, last) do
    first = cursor.checkpoint + 1

    cond do
      first > last ->
        cursor

      first < lab.oldest ->
        %{cursor | status: :lost}

      cursor.fail_next ->
        apply_batch(cursor, first, first) |> crash(first)

      true ->
        %{apply_batch(cursor, first, last) | checkpoint: last, pending_key: nil, invalidate: nil}
    end
  end

  defp apply_batch(cursor, first, last) do
    repeated = max(0, min(last, cursor.highest_effect) - first + 1)
    prevented = if cursor.deduplicate && cursor.pending_key in first..last, do: 1, else: 0

    %{
      cursor
      | effects: cursor.effects + last - first + 1 - prevented,
        highest_effect: max(cursor.highest_effect, last),
        duplicates: cursor.duplicates + repeated - prevented,
        prevented: cursor.prevented + prevented
    }
  end

  defp crash(cursor, id) do
    # O cursor só pode repetir o primeiro ID após o checkpoint. Após confirmar,
    # a chave sai deste modelo limitado, sem alterar a semântica do destino.
    key = if cursor.deduplicate, do: id, else: cursor.pending_key

    %{
      cursor
      | status: :offline,
        enabled: false,
        fail_next: false,
        last_crash: id,
        pending_key: key
    }
  end
end
