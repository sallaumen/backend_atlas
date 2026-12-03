defmodule BackendAtlas.Capacity.RedisLab.OutputBuffer do
  @moduledoc """
  Uma conexão independente com PSUBSCRIBE pedido.*. Cada notificação ocupa
  1 KiB no ensaio. A capacidade do socket é independente da do handler.
  O limite rígido encerra a conexão na notificação que o atinge; IDs posteriores do lote já encontram a conexão fechada.
  """
  @hard_limit 16
  @rates [:unlimited, 0, 2, 4, 8, 16, 32]
  defstruct rate: :unlimited,
            open: true,
            server: 0,
            client: 0,
            offered: 0,
            transferred: 0,
            processed: 0,
            server_discard: 0,
            missed: 0,
            trips: 0,
            last_trip: nil,
            last_id: nil,
            written: 0,
            handled: 0

  def limit, do: @hard_limit
  def rates, do: @rates
  def configure(state, rate) when rate in @rates, do: %{state | rate: rate}
  def reconnect(state), do: %{state | open: true}

  def disconnect(state),
    do: %{state | server_discard: state.server_discard + state.server, server: 0}

  def advance(state, count, room) do
    state = %{state | offered: state.offered + count, written: 0, handled: 0}

    state =
      if state.open and room.online do
        write(state, count, room)
      else
        %{state | missed: state.missed + count}
      end

    work = if room.online, do: min(state.client, room.consumer_rate), else: 0
    %{state | client: state.client - work, processed: state.processed + work, handled: work}
  end

  defp write(state, count, room) do
    ready = state.server + count
    sent = if state.rate == :unlimited, do: ready, else: min(state.rate, ready)
    remainder = ready - sent
    last_id = if sent > 0, do: room.published - remainder, else: state.last_id

    next = %{
      state
      | server: remainder,
        written: sent,
        client: state.client + sent,
        transferred: state.transferred + sent,
        last_id: last_id
    }

    if remainder >= @hard_limit do
      absent = remainder - @hard_limit

      %{
        next
        | open: false,
          server: 0,
          missed: next.missed + absent,
          server_discard: next.server_discard + @hard_limit,
          trips: state.trips + 1,
          last_trip: %{
            second: room.second,
            discarded: @hard_limit,
            id: room.published - absent,
            absent: absent
          }
      }
    else
      next
    end
  end
end
