defmodule BackendAtlasWeb.DistributionView do
  @moduledoc "Projeção e referências de leitura do experimento de distribuição."
  alias BackendAtlas.Lab.{Catalog, Distribution}

  def build(state, previous_count) do
    partitions = Distribution.partitions(state)
    first_new = max((previous_count || state.published) + 1, state.published - 3)

    [
      partitions: partitions,
      records: Distribution.recent_records(state),
      state: state,
      profile: Catalog.profile(state.profile),
      first_new: first_new,
      can_share: Distribution.shared?(state.profile),
      topology: topology(state.profile, state.mode),
      source: source(state.profile),
      lanes: for(side <- [:a, :b], do: lane(state, side, first_new, partitions))
    ]
  end

  defp lane(state, side, first_new, partitions) do
    recent = Distribution.recent(state, side)
    label = if side == :a, do: "A", else: "B"
    assigned = for p <- partitions, side in p.sides, do: "P#{p.id}"

    %{
      side: side,
      label: label,
      idle: state.profile == :kafka and assigned == [],
      assigned: assigned,
      name: lane_name(state.profile, state.mode, label),
      count: Distribution.deliveries(state, side),
      recent: recent,
      arrived: Enum.filter(recent, &(&1 >= first_new))
    }
  end

  defp lane_name(profile, :independent, label) when profile in [:sqs, :rabbitmq],
    do: "Fila " <> label

  defp lane_name(:kafka, :independent, label), do: "Grupo " <> label
  defp lane_name(:kafka, :shared, label), do: "Consumidor " <> label
  defp lane_name(:mongo, _, label), do: "Change stream " <> label
  defp lane_name(:redis, _, label), do: "Assinatura " <> label
  defp lane_name(_, :shared, label), do: "Worker " <> label

  defp topology(:sqs, :independent),
    do:
      {:topic, "Tópico SNS",
       "Duas filas SQS assinam o tópico. Cada fila recebe uma cópia e seu próprio worker conclui a leitura."}

  defp topology(:sqs, :shared),
    do:
      {:queue, "Fila SQS",
       "Uma fila assina o SNS. Neste percurso, dois workers alternam as leituras e excluem a mensagem antes do fim da visibilidade."}

  defp topology(:rabbitmq, :independent),
    do:
      {:exchange, "Exchange direct",
       "Duas filas têm um binding com a mesma routing key. O exchange roteia cada publicação para ambas."}

  defp topology(:rabbitmq, :shared),
    do:
      {:queue, "Fila AMQP",
       "Uma fila recebe do exchange. Escolhemos um percurso em que os dois workers alternam as entregas e confirmam cada uma."}

  defp topology(:kafka, :independent),
    do:
      {:partition, "Partições",
       "A e B leem em grupos independentes. Cada grupo percorre todas as partições e mantém seu próprio progresso em cada uma."}

  defp topology(:kafka, :shared),
    do:
      {:partition, "Partições",
       "A e B pertencem ao mesmo grupo clássico. Cada partição tem um único leitor. Neste ensaio atribuímos as pares a A e as ímpares a B."}

  defp topology(:mongo, :independent),
    do:
      {:database, "Coleção",
       "Dois observadores abriram change streams na mesma coleção antes da primeira escrita. Cada cursor observa cada mudança."}

  defp topology(:redis, :independent),
    do:
      {:channel, "Canal Redis",
       "Dois clientes já assinaram o mesmo canal. Cada publicação é enviada aos dois assinantes conectados."}

  defp source(:kafka),
    do:
      {"Grupos de consumidores",
       "https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html"}

  defp source(:rabbitmq),
    do: {"Tipos de exchange", "https://www.rabbitmq.com/docs/exchanges"}

  defp source(:sqs),
    do:
      {"Fan-out SNS com SQS",
       "https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html"}

  defp source(:redis),
    do: {"Assinaturas de canal", "https://redis.io/docs/latest/develop/pubsub/"}

  defp source(:mongo),
    do: {"Observadores de mudanças", "https://www.mongodb.com/docs/manual/changestreams/"}
end
