defmodule BackendAtlas.Capacity.KafkaReplicas do
  @moduledoc """
  Colocação circular das réplicas de uma partição. O log confirmado define
  a fronteira segura para eleição. Falhas preservam o disco de cada broker.
  Cada réplica guarda apenas o seu próximo offset, independentemente da carga.
  """

  defstruct members: [], ends: %{}, leader: nil, isr: [], eligible: []

  def place(partition, config, log_end) do
    members =
      for position <- 0..(config.replication_factor - 1),
          do: rem(partition + position, config.brokers) + 1

    %__MODULE__{members: members, eligible: members, ends: Map.new(members, &{&1, log_end})}
    |> elect(config, log_end)
  end

  def elect(replicas, config, log_end) do
    isr =
      Enum.filter(replicas.members, fn id ->
        id not in config.offline_brokers and replicas.ends[id] == log_end
      end)

    eligible =
      Map.get_lazy(replicas, :eligible, fn ->
        # Antes da migração, a eleição usava o fim confirmado de cada cópia.
        Enum.filter(replicas.members, &(replicas.ends[&1] == log_end))
      end)

    candidates = Enum.filter(isr, &(&1 in eligible))
    leader = if replicas.leader in candidates, do: replicas.leader, else: List.first(candidates)

    if leader do
      Map.merge(replicas, %{leader: leader, isr: isr, eligible: isr})
    else
      Map.merge(replicas, %{leader: nil, isr: [], eligible: eligible})
    end
  end

  def writable?(replicas, min_isr), do: length(replicas.isr) >= min_isr

  # As escritas aceitas já estão em todo o ISR. Seguidores disponíveis que
  # estavam atrasados copiam do líder no fim da janela e só então voltam ao ISR.
  def replicate(%{leader: nil} = replicas, _config, _log_end), do: replicas

  def replicate(replicas, config, log_end) do
    budget = Map.get(config, :catchup_rate, 0)

    ends =
      Enum.reduce(replicas.members -- config.offline_brokers, replicas.ends, fn id, ends ->
        next =
          if id in replicas.isr or budget == 0, do: log_end, else: min(log_end, ends[id] + budget)

        Map.put(ends, id, next)
      end)

    elect(%{replicas | ends: ends}, config, log_end)
  end
end
