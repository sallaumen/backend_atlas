defmodule BackendAtlas.Capacity.Recipes do
  @moduledoc "Condições iniciais reprodutíveis para ensaios independentes de protocolo."
  alias BackendAtlas.Capacity.Model

  @experiments [
    %{
      id: :slow_socket,
      slug: "socket-lento",
      service: :redis,
      title: "Memória do servidor ou do assinante?",
      question:
        "O assinante processa 2/s e recebe 6 publicações/s. Em qual memória a pressão cresce se o socket para de ler?",
      observe:
        "Deixe o socket parado até o limite. Volte a permitir leitura livre e reconecte a sonda. Compare o buffer de saída no servidor com as notificações que a aplicação já recebeu.",
      config: [producer_rate: 6, consumer_rate: 2, workers: 2],
      commands: [{:socket_rate, 0}],
      anchor: "redis-socket"
    },
    %{
      id: :dlx_destination,
      slug: "dlx-indisponivel",
      service: :rabbitmq,
      title: "O destino do DLX caiu",
      question:
        "Duas filas quorum rejeitam o mesmo ID enquanto o destino está fora. Qual delas ainda consegue entregá-lo depois?",
      observe:
        "Deixe três amostras chegarem. Restabeleça o destino e compare o descarte e os IDs retidos. Depois perca uma confirmação interna e siga o ID repetido na DLQ.",
      config: [producer_rate: 4, consumer_rate: 2, workers: 2],
      commands: [{:section, "dlx"}, {:dlx_destination, :unavailable}],
      anchor: "live-rabbitmq"
    },
    %{
      id: :queue_host_down,
      slug: "queda-do-no",
      service: :rabbitmq,
      title: "O nó da classic caiu",
      question:
        "N1 tinha a única cópia da fila classic e liderava a quorum. Se o mesmo produtor continuar oferecendo 4 IDs/s a cada fila, qual delas ainda confirma?",
      observe:
        "Veja quem assumiu a liderança e onde as ofertas aguardam. Desligue N2 para retirar a maioria. Religue N1 e acompanhe a retomada de cada fila.",
      config: [producer_rate: 4, consumer_rate: 2, workers: 2],
      commands: [{:section, "queues"}, {:replica, 1}],
      anchor: "live-rabbitmq",
      source: "https://www.rabbitmq.com/docs/quorum-queues#leader-election"
    },
    %{
      id: :confirm,
      slug: "confirm-perdido",
      service: :rabbitmq,
      title: "Uma publicação, dois envelopes",
      question:
        "O produtor publica M001 e perde a resposta depois da gravação. Ao repetir, a fila marca a segunda entrega como reentrega?",
      observe:
        "Siga os dois envelopes de M001. Compare a chave de negócio, o sinal redelivered e o número de efeitos que a chave atômica deixou passar.",
      config: [producer_rate: 1, consumer_rate: 2, workers: 2],
      commands: [:idempotent, :lose_confirm],
      anchor: "live-rabbitmq"
    },
    %{
      id: :prefetch,
      slug: "prefetch-sem-ack",
      service: :rabbitmq,
      title: "O handler terminou e a fila parou",
      question:
        "Dois consumidores têm prefetch 1 e seguram o ACK. A fila continua entregando depois dos primeiros dois efeitos?",
      observe:
        "Observe prontos e não confirmados. Deixe o sistema rodar, libere os ACKs e compare a janela seguinte com o saldo já acumulado.",
      config: [producer_rate: 6, consumer_rate: 2, workers: 2],
      commands: [{:prefetch, 1}, :hold],
      anchor: "live-rabbitmq"
    },
    %{
      id: :slow_reader,
      slug: "leitor-lento",
      service: :rabbitmq,
      title: "Um leitor parado, outro a 8/s",
      question:
        "C1 aceita entregas mas processa 0/s. C2 processa até 8/s. Se o prefetch mudar de 1 para 8, quantas mensagens cada canal pode segurar?",
      observe:
        "Espere dois segundos com prefetch 1. C1 segura um ID e C2 processa 1/s. Mude só o prefetch para 8: C1 passará a segurar oito IDs e C2 poderá processar 8/s. Compare buffer, sem ACK e medidos.",
      config: [producer_rate: 8, consumer_rate: 8, workers: 2],
      commands: [{:prefetch, 1}, {:reader_rate, 1, 0}],
      anchor: "rb-channel-controls",
      source: "https://www.rabbitmq.com/docs/consumer-prefetch"
    },
    %{
      id: :bandwidth,
      slug: "banda",
      service: :kafka,
      title: "Quatro partições, um broker ocupado",
      question:
        "Quatro leitores de 4/s têm quatro partições. Quanto o grupo lê se todos dependem de um broker com 4 KiB/s?",
      observe:
        "Compare um e dois brokers mantendo as partições e leitores. Depois concentre a chave na P0 e aguarde as outras partições drenarem.",
      config: [
        producer_rate: 12,
        consumer_rate: 4,
        workers: 4,
        partitions: 4,
        brokers: 1,
        fetch_kib: 4
      ],
      commands: [],
      anchor: "cap-kafka-budget"
    },
    %{
      id: :unequal_leaders,
      slug: "tres-brokers",
      service: :kafka,
      title: "Por que o Kafka lê 10 mas só sustenta 8?",
      question:
        "Quatro partições equilibradas usam três brokers de 4 KiB/s. Com entrada de 12 IDs/s, um broker lidera duas partições. Onde ficam os dois registros que sobram a cada segundo?",
      observe:
        "Veja quanto cada broker serviu. Compare o saldo de P0 e P3 com P1 e P2. Abra a previsão e confronte a entrada sustentável com a leitura feita no último segundo.",
      config: [
        producer_rate: 12,
        consumer_rate: 4,
        workers: 4,
        partitions: 4,
        brokers: 3,
        fetch_kib: 4
      ],
      commands: [],
      anchor: "cap-kafka-budget"
    },
    %{
      id: :isr,
      slug: "eleicao-e-isr",
      service: :kafka,
      title: "Um líder disponível pode recusar a escrita",
      question:
        "Com acks=all, RF 2 e ISR mínimo 2, o que acontece a leituras e escritas quando você desliga o líder de P0?",
      observe:
        "Derrube o broker que lidera P0. Confira quem virou líder, a lista ISR, as tentativas recusadas e se o saldo confirmado ainda pode ser lido.",
      config: [
        producer_rate: 10,
        consumer_rate: 2,
        workers: 2,
        brokers: 2,
        partitions: 2,
        replication_factor: 2,
        min_isr: 2
      ],
      commands: [],
      anchor: "cap-cluster"
    },
    %{
      id: :repair_replica,
      slug: "replica-atrasada",
      service: :kafka,
      title: "O broker voltou. Quando ele pode assumir?",
      question:
        "A origem grava quatro IDs/s e a cópia que regressa recupera dois offsets/s. Reconectar é suficiente para alcançar o líder?",
      observe:
        "Desligue B2 por três segundos e religue. Compare os finais do log. Leve a produção a zero e veja o momento em que B2 volta ao ISR.",
      config: [
        producer_rate: 4,
        consumer_rate: 2,
        workers: 2,
        partitions: 1,
        brokers: 3,
        replication_factor: 2,
        min_isr: 1,
        catchup_rate: 2
      ],
      commands: [],
      anchor: "cap-copy-grid"
    },
    %{
      id: :receipt,
      slug: "corrida-de-recibos",
      service: :sqs,
      title: "O recibo venceu durante o trabalho",
      question:
        "O primeiro handler leva quatro segundos e a visibilidade vence em dois. Qual recibo o próximo consumidor recebe?",
      observe:
        "Acompanhe R1 e R2 para o mesmo ID. Aumente a visibilidade para 8 s e veja em quais recepções essa mudança passou a valer.",
      config: [producer_rate: 2, consumer_rate: 2, workers: 2],
      commands: [{:visibility, 2}, {:work, 4}],
      anchor: "live-sqs"
    },
    %{
      id: :fifo_heads,
      slug: "grupos-fifo",
      service: :sqs,
      title: "Um grupo espera, o outro continua",
      question:
        "Dois leitores recebem um ID por vez. O primeiro recibo do grupo A fica sem exclusão. Com dois grupos, quem pode trabalhar durante os três segundos de visibilidade?",
      observe:
        "Siga M001 nos dois ensaios. Compare as exclusões de B enquanto A espera e identifique em que segundo M001 volta a ser recebido.",
      config: [producer_rate: 10, consumer_rate: 2, workers: 2],
      commands: [{:fifo, {:arm, true}}],
      anchor: "sqs-fifo"
    },
    %{
      id: :collection_drop,
      slug: "colecao-recriada",
      service: :mongo,
      title: "Mesmo nome, outra coleção",
      question:
        "O drop fechou o stream de estudo.pedidos. Se o token de invalidate ainda estiver no oplog, qual método permite observar a nova coleção?",
      observe:
        "No cursor 1, teste resumeAfter e depois startAfter com o mesmo token. Mantenha o cursor 2 fechado, escolha a janela de 12 e deixe passar 12 novas escritas. Confira a segunda tentativa de startAfter.",
      config: [producer_rate: 2, consumer_rate: 4, workers: 2],
      commands: [{:window, 60}, :recreate],
      anchor: "mongo-collection"
    },
    %{
      id: :oplog,
      slug: "janela-do-oplog",
      service: :mongo,
      title: "Um cursor fica para trás",
      question:
        "Dois cursores observam as mesmas escritas. Um deles para enquanto doze posições de histórico giram. O token antigo ainda basta?",
      observe:
        "O cursor 1 começa pausado e o 2 segue a origem. Espere mais de 12 novas mudanças, retome o primeiro e leia as posições que ainda consegue alcançar.",
      config: [producer_rate: 4, consumer_rate: 4, workers: 2],
      commands: [{:window, 12}, {:pause, 1}],
      anchor: "live-mongo"
    },
    %{
      id: :pattern,
      slug: "canal-e-padrao",
      service: :redis,
      title: "Um publish chega duas vezes ao cliente",
      question:
        "Um cliente assina pedido.pago e pedido.* simultaneamente. Quantas notificações recebe por publicação ímpar?",
      observe:
        "Procure message e pmessage para o mesmo ID, desconecte apenas o primeiro assinante e confira quais IDs a reconexão consegue recuperar.",
      config: [producer_rate: 4, consumer_rate: 4, workers: 2],
      commands: [{:mode, 1, :both}],
      anchor: "live-redis"
    }
  ]

  def all, do: @experiments
  def for_service(service), do: Enum.filter(@experiments, &(&1.service == service))

  def lookup(service, slug),
    do: Enum.find(@experiments, &(&1.service == service and &1.slug == slug))

  def fetch!(id),
    do: Enum.find(@experiments, &(&1.id == id)) || raise(ArgumentError, "ensaio desconhecido")

  def model(recipe), do: Enum.reduce(recipe.config, Model.new(), &Model.configure(&2, &1))
end
