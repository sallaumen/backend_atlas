defmodule BackendAtlas.Lab.Distribution do
  @moduledoc """
  Experimento sem falhas com dois consumidores.

  Cada publicação atualiza projeções limitadas para os três tamanhos de tópico.
  Trocar a configuração permite comparar os mesmos IDs e as mesmas chaves como
  se o tópico tivesse aquela configuração desde a primeira publicação.
  """
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlas.Lab.Distribution.KafkaLog

  @type mode :: :independent | :shared
  @type side :: :a | :b
  @type partition_count :: 1..3
  @type t :: %__MODULE__{
          profile: Catalog.profile_id(),
          mode: mode(),
          published: non_neg_integer(),
          partition_count: partition_count(),
          logs: KafkaLog.t()
        }
  defstruct profile: :sqs, mode: :independent, published: 0, partition_count: 1, logs: %{}

  @window 6
  @sample_keys ~w(conta-40 conta-44 conta-46 conta-40)

  @spec shared?(Catalog.profile_id()) :: boolean()
  def shared?(profile), do: profile in [:sqs, :rabbitmq, :kafka]

  @spec configure(t(), Catalog.profile_id(), mode()) :: t()
  def configure(state, profile, mode) do
    %{state | profile: profile, mode: if(shared?(profile), do: mode, else: :independent)}
  end

  @spec resize(t(), partition_count()) :: t()
  def resize(state, count) when count in 1..3, do: %{state | partition_count: count}

  @spec clear(t()) :: t()
  def clear(state), do: %{state | published: 0, logs: %{}}

  @spec publish(t(), 1 | 4) :: t()
  def publish(state, 4), do: Enum.reduce(@sample_keys, state, &append(&2, &1))

  def publish(state, 1),
    do: append(state, Enum.at(@sample_keys, rem(state.published, length(@sample_keys))))

  @spec publish_key(t(), String.t()) :: {:ok, t()} | {:error, :invalid_key}
  def publish_key(state, key) when is_binary(key) and byte_size(key) <= 192 do
    key = String.trim(key)

    if String.valid?(key) and String.length(key) in 1..48 do
      {:ok, append(state, key)}
    else
      {:error, :invalid_key}
    end
  end

  def publish_key(_state, _key), do: {:error, :invalid_key}

  defp append(state, key) do
    id = state.published + 1
    %{state | published: id, logs: KafkaLog.append(state.logs, id, key)}
  end

  @doc "Projeta todos os IDs da fonte comum no tópico de chaves cíclicas deste experimento."
  @spec from_source(t(), non_neg_integer()) :: t()
  def from_source(state, published) when is_integer(published) and published >= 0 do
    %{state | published: published, logs: KafkaLog.from_cycle(published, @sample_keys)}
  end

  @doc "Localiza um ID da fonte cíclica nas três topologias, inclusive após sair da amostra da tela."
  @spec locate_source(t(), pos_integer()) :: {:ok, map()} | :error
  def locate_source(%{published: count}, id) when is_integer(id) and id in 1..count//1 do
    logs = KafkaLog.from_cycle(id, @sample_keys)

    positions =
      Map.new(1..3, fn size ->
        record = logs |> KafkaLog.describe(size, :shared) |> KafkaLog.newest() |> List.last()
        {size, record}
      end)

    {:ok, positions}
  end

  def locate_source(_state, _id), do: :error

  @spec partitions(t()) :: [KafkaLog.partition()]
  def partitions(state), do: KafkaLog.describe(state.logs, state.partition_count, state.mode)

  @doc "Publicações recentes em ordem de emissão pelo produtor do laboratório."
  @spec recent_records(t()) :: [KafkaLog.publication()]
  def recent_records(state), do: KafkaLog.newest(partitions(state))

  @spec deliveries(t(), side()) :: non_neg_integer()
  def deliveries(%{mode: :independent, published: count}, _side), do: count

  def deliveries(%{profile: :kafka} = state, side),
    do: state |> assigned(side) |> Enum.sum_by(& &1.count)

  def deliveries(%{published: count}, :a), do: div(count + 1, 2)
  def deliveries(%{published: count}, :b), do: div(count, 2)

  @doc "Últimos seis IDs recebidos, apresentados em ordem de publicação."
  @spec recent(t(), side()) :: [pos_integer()]
  def recent(%{profile: :kafka} = state, side),
    do: state |> assigned(side) |> KafkaLog.newest() |> Enum.map(& &1.id)

  def recent(state, side) do
    count = deliveries(state, side)
    for index <- max(1, count - @window + 1)..count//1, do: id_at(state.mode, side, index)
  end

  defp assigned(state, side), do: Enum.filter(partitions(state), &(side in &1.sides))

  defp id_at(:independent, _side, index), do: index
  defp id_at(:shared, :a, index), do: 2 * index - 1
  defp id_at(:shared, :b, index), do: 2 * index
end
