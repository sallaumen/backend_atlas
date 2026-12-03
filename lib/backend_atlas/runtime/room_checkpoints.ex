defmodule BackendAtlas.Runtime.RoomCheckpoints do
  @moduledoc """
  Guarda o último estado confirmado fora do processo da sala. Uma sala aberta
  mantém o checkpoint inclusive durante uma pausa prolongada. Depois de uma
  queda, a última cópia fica disponível por trinta minutos. Quando a sala
  expira por inatividade, o descarte é imediato.
  """
  use GenServer
  @ttl :timer.minutes(30)

  def start_link(_), do: GenServer.start_link(__MODULE__, nil, name: __MODULE__)

  def ensure_started do
    if :ets.whereis(__MODULE__) == :undefined do
      case DynamicSupervisor.start_child(BackendAtlas.CapacitySupervisor, __MODULE__) do
        {:ok, _pid} -> :ok
        {:error, {:already_started, _pid}} -> :ok
      end
    end

    :ok
  end

  def remember(key, state) do
    # A chave é única por sala. O dono da tabela acompanha a morte desse
    # processo para iniciar o relógio de recuperação só depois da queda.
    if owner(key) != self(), do: GenServer.call(__MODULE__, {:watch, key, self()})

    record =
      Map.take(state, [:model, :running, :run_id, :studies, :recipe_id, :meters, :kafka_journal])

    true = :ets.insert(__MODULE__, {key, {:active, self()}, record})
    :ok
  end

  defp owner(key) do
    case :ets.lookup_element(__MODULE__, key, 2, nil) do
      {:active, pid} -> pid
      _ -> nil
    end
  end

  def recover(key) do
    case :ets.lookup(__MODULE__, key) do
      [{^key, {:active, _pid}, snapshot}] -> snapshot
      [{^key, stamp, snapshot}] when is_integer(stamp) -> if now() - stamp < @ttl, do: snapshot
      [] -> nil
    end
  end

  def forget(key), do: :ets.delete(__MODULE__, key)

  @impl true
  def init(nil) do
    :ets.new(__MODULE__, [
      :named_table,
      :set,
      :public,
      read_concurrency: true,
      write_concurrency: true
    ])

    Process.send_after(self(), :prune, @ttl)
    {:ok, %{}}
  end

  @impl true
  def handle_call({:watch, key, pid}, _from, monitors) do
    {:reply, :ok, Map.put(monitors || %{}, Process.monitor(pid), key)}
  end

  @impl true
  def handle_info({:DOWN, ref, :process, pid, _}, monitors) do
    {key, remaining} = Map.pop(monitors || %{}, ref)
    # Uma sala nova pode já ter reutilizado a chave. Só marca como inativo
    # o checkpoint se o mesmo PID ainda for o dono no instante da escrita.
    :ets.select_replace(__MODULE__, [{{key, {:active, pid}, :"$1"}, [], [{{key, now(), :"$1"}}]}])
    {:noreply, remaining}
  end

  def handle_info(:prune, state) do
    cutoff = now() - @ttl

    :ets.select_delete(__MODULE__, [
      {{:_, :"$1", :_}, [{:is_integer, :"$1"}, {:<, :"$1", cutoff}], [true]}
    ])

    Process.send_after(self(), :prune, @ttl)
    {:noreply, state}
  end

  defp now, do: System.monotonic_time(:millisecond)
end
