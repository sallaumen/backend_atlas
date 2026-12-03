defmodule BackendAtlas.Lab.FailureGuide do
  @moduledoc """
  Fichas operacionais dos cinco perfis de estudo. Descrevem quem decide o
  destino de uma falha e onde conferir essa decisão na documentação primária.
  """
  @entries [
    %{
      id: :sqs,
      destination: "Fila de mensagens mortas",
      evidence:
        "A redrive policy da fila de origem conta recepções do envelope. Uma queda antes de executar o handler também consome uma tentativa.",
      recovery:
        "Corrija o consumidor e faça redrive. A fila recebe outro MessageId e a chave de negócio acompanha a mensagem.",
      sources: [
        {"DLQ da fila",
         "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html"},
        {"Redrive",
         "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html"},
        {"DLQ da assinatura SNS",
         "https://docs.aws.amazon.com/sns/latest/dg/sns-dead-letter-queues.html"}
      ]
    },
    %{
      id: :rabbitmq,
      destination: "Exchange de falhas → fila",
      evidence:
        "Neste perfil o worker conta erros e rejeita sem requeue na segunda falha. O DLX usa o binding para alcançar a fila de falhas.",
      recovery:
        "Corrija o handler e verifique a rota. O operador republica, confere roteamento e confirmação, depois dá ACK na fila de falhas.",
      sources: [
        {"Dead-letter exchanges", "https://www.rabbitmq.com/docs/dlx"},
        {"Confirmações", "https://www.rabbitmq.com/docs/confirms"}
      ]
    },
    %{
      id: :kafka,
      destination: "Retry na partição",
      evidence:
        "O consumidor do ensaio mantém o offset pendente e volta ao registro. Outros membros do mesmo grupo podem trabalhar em outras partições.",
      recovery:
        "Corrija o handler para que o consumo avance. Um tópico de erros exigiria uma política adicional de publicação e commit. Kafka Connect tem configuração própria de DLQ para sink connectors.",
      sources: [
        {"Posição do consumidor",
         "https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html"},
        {"Erros no Kafka Connect", "https://kafka.apache.org/43/kafka-connect/user-guide/"}
      ]
    },
    %{
      id: :mongo,
      destination: "Retomada por observador",
      evidence:
        "A aplicação guarda um token por observador. Neste ensaio, uma falha antes do checkpoint deixa o mesmo evento no percurso de retomada.",
      recovery:
        "Corrija o handler e retome com histórico suficiente. Se o token estiver fora do oplog, reconcilie as mudanças e estabeleça um novo ponto de leitura.",
      sources: [
        {"Change streams e retomada", "https://www.mongodb.com/docs/manual/changeStreams/"},
        {"Oplog", "https://www.mongodb.com/docs/manual/core/replica-set-oplog/"}
      ]
    },
    %{
      id: :redis,
      destination: "Cópia perdida por assinante",
      evidence:
        "O canal entrega a quem estava inscrito. A falha de um assinante pode eliminar sua cópia enquanto outro conclui o processamento.",
      recovery:
        "Reconectar permite receber publicações futuras. Recuperar a anterior exigiria outra fonte de dados que a tenha conservado.",
      sources: [{"Garantias de Redis Pub/Sub", "https://redis.io/docs/latest/develop/pubsub/"}]
    }
  ]

  def entries, do: @entries
end
