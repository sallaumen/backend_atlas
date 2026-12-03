defmodule BackendAtlas.Observatory.Flow do
  @moduledoc """
  Simulação contínua governada por relógio virtual. Cada tick executa uma fase
  por leitor. A fonte usa os mesmos IDs e a mesma janela de falhas nos cinco serviços.
  """
  alias BackendAtlas.Observatory.{Consumer, KafkaRouting, Lane, Membership, Projection, Traffic}

  @profiles [:sqs, :rabbitmq, :kafka, :mongo, :redis]
  @capacity 192
  @period 3

  defstruct tick: 0,
            published: 0,
            workers: 2,
            partitions: 1,
            faults: false,
            seed: 42,
            online: true,
            linked: true,
            network_state: :online,
            retransmissions: 0,
            last_retransmission: nil,
            blocked: 0,
            poison_next: false,
            source_run_id: nil,
            source_second: 0,
            lanes: []

  @type t :: %__MODULE__{}

  @spec new() :: t()
  def new, do: %__MODULE__{lanes: Enum.map(@profiles, &Lane.new/1)}

  @spec step(t()) :: t()
  def step(state) do
    window(state, if(rem(state.tick + 1, @period) == 0, do: 1, else: 0))
  end

  @doc "Aplica a configuração da fonte também quando o relógio está parado."
  def sync_source(state, view) do
    state =
      if state.source_run_id == view.run_id do
        state
      else
        restart(%{state | source_run_id: view.run_id, source_second: 0})
      end

    state
    |> command({:partitions, view.partitions})
    |> command({:workers, view.workers})
    |> sync_link(view.online)
  end

  defp sync_link(%{online: online} = state, online), do: state
  defp sync_link(state, online), do: command(state, if(online, do: :connect, else: :disconnect))

  @doc """
  Uma janela da fonte traz os IDs e as partições reais daquele segundo.
  Uma janela vazia também avança uma fase dos handlers. O ensaio isolado usa
  uma quantidade de ofertas e atribuição circular determinística.
  """
  @spec window(t(), map() | 0..100) :: t()
  def window(state, %{window_ids: arrivals, second: second} = view) do
    state = sync_source(state, view)

    if second > state.source_second do
      advance(%{state | source_second: second}, arrivals)
    else
      state
    end
  end

  def window(state, offered) when offered in 0..100, do: advance(state, batch(state, offered))

  defp advance(state, arrivals) do
    state = refresh(%{state | tick: state.tick + 1})
    state = offer(state, arrivals, false)
    map_lanes(state, &Consumer.advance(&1, state))
  end

  defp batch(state, count) do
    for n <- 1..count//1 do
      id = state.published + n
      %{id: id, partition: KafkaRouting.partition(id, state.partitions)}
    end
  end

  @spec command(t(), term()) :: t()
  def command(state, :publish), do: offer(state, batch(state, 1), false)
  def command(state, :burst), do: offer(state, batch(state, 2), false)
  def command(state, :poison), do: offer(state, batch(state, 1), true)
  def command(state, :watch_next), do: map_lanes(state, &Lane.watch_next/1)
  def command(state, :arm_poison), do: %{state | poison_next: !state.poison_next}
  def command(state, :redrive), do: map_lanes(state, &Lane.redrive(&1, state.tick))

  def command(state, {:redrive, service, id, generation})
      when service in [:sqs, :rabbitmq] and is_integer(id) and id > 0 and
             is_integer(generation) and generation > 0 do
    map_lanes(state, fn
      %{id: ^service} = lane -> Lane.redrive(lane, state.tick, id, generation)
      lane -> lane
    end)
  end

  def command(state, :repair), do: map_lanes(state, &Lane.repair/1)
  def command(state, :disconnect), do: refresh(%{state | online: false})
  def command(state, :connect), do: refresh(%{state | online: true})
  def command(state, :reset), do: restart(state)

  def command(state, {:faults, enabled}) when is_boolean(enabled),
    do: refresh(%{state | faults: enabled})

  def command(state, {:seed, seed}) when seed in 1..999_999,
    do: refresh(%{state | seed: seed})

  def command(%{workers: previous} = state, {:workers, count})
      when count in 1..4 and count != previous,
      do: %{state | workers: count} |> map_lanes(&Membership.resize(&1, count, state.tick))

  def command(%{partitions: previous} = state, {:partitions, count})
      when count in 1..6 and count != previous,
      do: restart(%{state | partitions: count})

  def command(state, _), do: state

  defp restart(state) do
    retained =
      Map.take(state, [
        :workers,
        :partitions,
        :faults,
        :seed,
        :online,
        :source_run_id,
        :source_second
      ])

    new() |> Map.merge(retained) |> refresh()
  end

  defp offer(state, [], _poison), do: state

  defp offer(state, [event | rest] = arrivals, poison) do
    if waiting?(state) do
      %{state | blocked: state.blocked + length(arrivals)}
    else
      %{state | published: state.published + 1, poison_next: false}
      |> map_lanes(&Lane.publish(&1, state, event, poison or state.poison_next))
      |> offer(rest, poison)
    end
  end

  @doc "Reserva um lugar por destino antes de aceitar uma nova publicação em qualquer uma das linhas."
  def waiting?(state) do
    Enum.any?(state.lanes, fn lane ->
      cost = if lane.id in [:mongo, :redis], do: state.workers, else: 1
      Lane.outstanding(lane) + cost > @capacity
    end)
  end

  defp refresh(state) do
    network = Traffic.network(state)
    previous = state.network_state
    state = %{state | linked: network != :cut, network_state: network}
    state = reconnect(state, previous, network)

    if network == :retransmitting and state.last_retransmission != state.tick do
      %{state | retransmissions: state.retransmissions + 1, last_retransmission: state.tick}
      |> map_lanes(
        &Lane.event(
          &1,
          :delay,
          nil,
          nil,
          state.tick,
          "O enlace dos leitores aguarda a retransmissão de um segmento por um ciclo."
        )
      )
    else
      state
    end
  end

  defp reconnect(state, previous, :cut) when previous != :cut,
    do: map_lanes(state, &Membership.disconnect(&1, state.tick))

  defp reconnect(state, :cut, network) when network != :cut,
    do:
      map_lanes(
        state,
        &Lane.event(&1, :online, nil, nil, state.tick, "Os leitores se reconectaram.")
      )

  defp reconnect(state, _, _), do: state

  defp map_lanes(state, fun), do: %{state | lanes: Enum.map(state.lanes, fun)}

  @spec view(t()) :: map()
  def view(state) do
    state
    |> Map.take([
      :tick,
      :published,
      :workers,
      :partitions,
      :faults,
      :seed,
      :online,
      :linked,
      :network_state,
      :retransmissions,
      :blocked,
      :poison_next
    ])
    |> Map.merge(%{
      rows: Enum.map(state.lanes, &Projection.row(&1, state)),
      period: @period,
      source_waiting: waiting?(state),
      poisoned: Enum.any?(state.lanes, &Lane.poisoned?/1),
      buffer_limit: @capacity
    })
  end
end
