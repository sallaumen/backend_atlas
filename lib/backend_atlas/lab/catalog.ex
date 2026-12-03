defmodule BackendAtlas.Lab.Catalog do
  @moduledoc """
  Perfis e roteiros do laboratório de mensageria.

  Os textos descrevem a configuração específica da bancada. As regras executáveis
  pertencem ao motor e os limites do modelo estão em `docs/semantica.md`.
  """

  @type profile_id :: :sqs | :rabbitmq | :kafka | :mongo | :redis
  @type scenario_id ::
          :offline | :before_ack | :retention | :happy | :early_ack | :handler_failure | :poison
  @type source :: %{label: String.t(), url: String.t()}
  @type profile :: %{
          id: profile_id(),
          name: String.t(),
          short: String.t(),
          category: String.t(),
          storage: String.t(),
          checkpoint: String.t(),
          topology: [String.t()],
          strength: String.t(),
          tradeoff: String.t(),
          sources: [source()]
        }
  @type scenario :: %{id: scenario_id(), title: String.t(), description: String.t()}

  @profiles [
    %{
      id: :sqs,
      name: "Amazon SNS + SQS",
      short: "SNS + SQS",
      category: "Tópico e fila Standard",
      storage:
        "A fila assinante guarda cada mensagem encaminhada pelo tópico até a exclusão ou o fim da retenção.",
      checkpoint: "DeleteMessage exclui a entrega usando o identificador recebido na leitura.",
      topology: ["Produtor", "SNS", "SQS", "Consumidor"],
      strength: "A fila absorve publicações durante a ausência do consumidor.",
      tradeoff:
        "Se a visibilidade vencer durante o trabalho, outra tentativa pode repetir o efeito.",
      sources: [
        %{
          label: "Assinatura SNS → SQS",
          url: "https://docs.aws.amazon.com/sns/latest/dg/sns-sqs-as-subscriber.html"
        },
        %{
          label: "Visibilidade no SQS",
          url:
            "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-visibility-timeout.html"
        },
        %{
          label: "Limite de recepções e DLQ",
          url:
            "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-dead-letter-queues.html"
        },
        %{
          label: "Reenvio a partir da DLQ",
          url:
            "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/sqs-configure-dead-letter-queue-redrive.html"
        },
        %{
          label: "Entrega Standard",
          url:
            "https://docs.aws.amazon.com/AWSSimpleQueueService/latest/SQSDeveloperGuide/standard-queues-at-least-once-delivery.html"
        }
      ]
    },
    %{
      id: :rabbitmq,
      name: "RabbitMQ",
      short: "RabbitMQ",
      category: "Exchange e fila AMQP",
      storage: "Uma chave de roteamento liga o exchange direct a uma fila durável já declarada.",
      checkpoint: "O basic.ack confirma a entrega no canal que a recebeu.",
      topology: ["Produtor", "Exchange", "Fila", "Consumidor"],
      strength:
        "A fila mantém trabalho pendente e recoloca uma entrega sem ACK quando o canal fecha.",
      tradeoff:
        "Reprocessar depois de uma queda pode repetir o efeito que o primeiro consumidor já aplicou.",
      sources: [
        %{label: "Confirmações e reentregas", url: "https://www.rabbitmq.com/docs/confirms"},
        %{label: "Exchange e roteamento", url: "https://www.rabbitmq.com/docs/exchanges"},
        %{label: "Encaminhamento por DLX", url: "https://www.rabbitmq.com/docs/dlx"},
        %{label: "Durabilidade de filas", url: "https://www.rabbitmq.com/docs/queues"}
      ]
    },
    %{
      id: :kafka,
      name: "Apache Kafka",
      short: "Kafka",
      category: "Log particionado",
      storage:
        "A partição mantém os registros pela política de retenção, inclusive depois da leitura.",
      checkpoint: "O grupo grava o offset do próximo registro que pretende ler.",
      topology: ["Produtor", "Partição", "Grupo"],
      strength: "Grupos independentes podem reler os mesmos registros enquanto o log os retém.",
      tradeoff:
        "Após uma queda, a distância entre o efeito e o commit pode causar repetição ou lacuna.",
      sources: [
        %{
          label: "Posição e commit",
          url:
            "https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html"
        },
        %{
          label: "Retenção do tópico",
          url: "https://kafka.apache.org/43/configuration/topic-configs/"
        },
        %{label: "Garantias de entrega", url: "https://kafka.apache.org/43/design/design/"}
      ]
    },
    %{
      id: :mongo,
      name: "MongoDB Change Streams",
      short: "MongoDB",
      category: "Captura de mudanças",
      storage:
        "O oplog sustenta a leitura das mudanças já confirmadas pela maioria no replica set.",
      checkpoint:
        "A aplicação salva o resume token para voltar ao ponto seguinte depois de reiniciar.",
      topology: ["Escrita", "Oplog", "Observador"],
      strength: "Um observador acompanha escritas da coleção e pode retomar de um token válido.",
      tradeoff:
        "Se o oplog perder o histórico necessário, a aplicação precisa reconciliar a lacuna.",
      sources: [
        %{label: "Eventos e retomada", url: "https://www.mongodb.com/docs/manual/changestreams/"},
        %{
          label: "Janela do oplog",
          url: "https://www.mongodb.com/docs/manual/core/replica-set-oplog/"
        }
      ]
    },
    %{
      id: :redis,
      name: "Redis Pub/Sub",
      short: "Redis",
      category: "Canal efêmero",
      storage:
        "O canal envia a publicação aos assinantes conectados. Não mantém histórico para reconexão.",
      checkpoint: "O protocolo Pub/Sub não oferece ACK nem posição de retomada.",
      topology: ["Produtor", "Canal", "Assinante"],
      strength: "Assinantes ativos recebem a publicação imediatamente, sem consulta periódica.",
      tradeoff: "Um assinante ausente perde o evento mesmo que volte logo após a publicação.",
      sources: [
        %{label: "Entrega no Pub/Sub", url: "https://redis.io/docs/latest/develop/pubsub/"}
      ]
    }
  ]

  @by_id Map.new(@profiles, &{&1.id, &1})

  @scenarios [
    %{
      id: :offline,
      title: "Consumidor desconectado",
      description:
        "Publique durante a desconexão. Ao voltar, descubra onde a mensagem esperou e quem consegue recebê-la."
    },
    %{
      id: :before_ack,
      title: "Queda após o efeito",
      description:
        "Aplique o efeito e interrompa o consumidor antes de confirmar. Compare as tentativas e os efeitos após a volta."
    },
    %{
      id: :handler_failure,
      title: "Erro no processamento",
      description:
        "Interrompa o handler antes do efeito e compare como cada aplicação tenta receber a mensagem outra vez."
    },
    %{
      id: :poison,
      title: "Mensagem venenosa",
      description:
        "Provoque duas falhas no mesmo pedido. Descubra quem decide quando isolá-lo e como ele volta à fila de origem."
    },
    %{
      id: :retention,
      title: "Retenção esgotada",
      description:
        "Deixe o consumidor ausente e atravesse a janela de retenção. Observe o que ainda pode ser recuperado."
    },
    %{
      id: :happy,
      title: "Entrega sem falha",
      description:
        "Acompanhe publicação, entrega, efeito e confirmação com o consumidor conectado."
    },
    %{
      id: :early_ack,
      title: "Confirmação antecipada",
      description:
        "Confirme o progresso e derrube o consumidor antes do efeito. Investigue por que o trabalho pode ficar incompleto."
    }
  ]

  @study_pairs %{
    before_ack: {:sqs, :sqs},
    poison: {:sqs, :rabbitmq},
    handler_failure: {:sqs, :rabbitmq},
    offline: {:sqs, :redis},
    happy: {:sqs, :kafka},
    early_ack: {:kafka, :rabbitmq},
    retention: {:kafka, :mongo}
  }
  @spec pair(scenario_id()) :: {profile_id(), profile_id()}
  def pair(scenario), do: Map.fetch!(@study_pairs, scenario)

  @spec profiles() :: [profile()]
  def profiles, do: @profiles

  @spec profile(profile_id()) :: profile()
  def profile(id), do: Map.fetch!(@by_id, id)

  @spec scenarios() :: [scenario()]
  def scenarios, do: @scenarios
end
