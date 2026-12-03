defmodule BackendAtlas.Runtime.RunCache do
  @moduledoc """
  Guarda a última transição confirmada da mesa no processo local por até 30
  minutos de inatividade. Cada montagem conectada recebe uma nova chave. Duas
  abas que abrem a mesma chave partem do mesmo estado e evoluem separadamente.
  """
  use GenServer

  alias BackendAtlas.Observatory.Flow

  @ttl 30 * 60 * 1_000
  @capacity 12

  def start_link(opts), do: GenServer.start_link(__MODULE__, nil, name: opts[:name] || __MODULE__)

  @spec open(term(), GenServer.server()) :: {String.t(), Flow.t()}
  def open(previous, server \\ __MODULE__), do: GenServer.call(server, {:open, previous})

  @spec save(String.t(), Flow.t(), GenServer.server()) :: :ok
  def save(key, %Flow{} = flow, server \\ __MODULE__),
    do: GenServer.call(server, {:save, key, flow})

  @impl true
  def init(nil) do
    schedule_cleanup()
    {:ok, %{}}
  end

  @impl true
  def handle_call({:open, previous}, _from, entries) do
    now = System.monotonic_time(:millisecond)
    entries = prune(entries, now)

    flow =
      case Map.fetch(entries, previous) do
        {:ok, {_time, flow}} -> flow
        :error -> Flow.new()
      end

    key = :crypto.strong_rand_bytes(18) |> Base.url_encode64(padding: false)
    {:reply, {key, flow}, put(entries, key, flow, now)}
  end

  def handle_call({:save, key, flow}, _from, entries) do
    {:reply, :ok, put(entries, key, flow, System.monotonic_time(:millisecond))}
  end

  @impl true
  def handle_info(:cleanup, entries) do
    schedule_cleanup()
    {:noreply, prune(entries, System.monotonic_time(:millisecond))}
  end

  defp put(entries, key, flow, now) do
    entries = Map.put(entries, key, {now, flow})

    if map_size(entries) <= @capacity do
      entries
    else
      {oldest, _entry} =
        entries |> Map.delete(key) |> Enum.min_by(fn {_key, {stamp, _}} -> stamp end)

      Map.delete(entries, oldest)
    end
  end

  defp prune(entries, now),
    do: Map.reject(entries, fn {_, {stamp, _flow}} -> now - stamp >= @ttl end)

  defp schedule_cleanup, do: Process.send_after(self(), :cleanup, @ttl)
end
