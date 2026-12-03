defmodule BackendAtlas.Lab.Finding do
  @moduledoc """
  Traduz o resultado observado em uma conclusão de estudo. Políticas do
  catálogo descrevem possibilidades. Esta leitura depende do traço executado.
  """
  alias BackendAtlas.Messaging.View

  @spec describe(View.t()) :: String.t()
  def describe(%{published: 0}), do: "Nenhuma publicação neste ensaio."

  def describe(%{published: n} = v) when n > 1 do
    "Para #{n} publicações, houve #{v.deliveries} entregas e #{v.effects} aplicações do efeito. " <>
      "Repetições do efeito: #{v.duplicates}. IDs sem caminho de processamento: #{v.missed}."
  end

  def describe(%{dead_letters: 1, profile: :sqs}),
    do:
      "Após duas entregas sem exclusão, a mensagem foi isolada na DLQ. Reenviá-la cria outro envelope para o mesmo evento de negócio."

  def describe(%{dead_letters: 1, profile: :rabbitmq}),
    do:
      "Na segunda falha, o worker rejeitou a mensagem e o exchange de falhas a encaminhou para a DLQ. O ID continua disponível para inspeção."

  def describe(%{duplicates: n} = v) when n > 0 do
    "O mesmo ID chegou #{v.deliveries} vezes e produziu #{v.effects} efeitos. " <>
      "A nova tentativa encontrou o efeito anterior já aplicado."
  end

  def describe(%{suppressed: n} = v) when n > 0 do
    "O mesmo ID chegou #{v.deliveries} vezes. O destino reconheceu a chave já usada e aplicou o efeito uma única vez."
  end

  def describe(%{missed: 1, profile: :redis, deliveries: 0}),
    do:
      "O canal tinha um assinante ausente ao publicar. A reconexão deixou esse ID sem entrega e sem efeito."

  def describe(%{missed: 1, profile: :redis}),
    do:
      "O push chegou ao cliente. A cópia local saiu antes do efeito e o canal não tem histórico para reenviar."

  def describe(%{missed: 1, blocked: true, profile: :mongo}),
    do:
      "O histórico necessário saiu do oplog. O token salvo já não permite alcançar essa mudança."

  def describe(%{missed: 1, retained: 1, profile: :kafka}),
    do:
      "O registro ainda está na partição. O commit levou o grupo além dele antes da aplicação do efeito."

  def describe(%{missed: 1} = v) do
    cond do
      observed?(v, :expired) ->
        "A retenção terminou antes de o consumidor concluir o trabalho. A cópia já saiu do serviço."

      observed?(v, :ack) ->
        "O progresso foi confirmado antes do efeito. Após a queda, este consumidor não voltou ao ID."

      true ->
        "O consumidor perdeu o caminho para aplicar o efeito. A linha do tempo identifica em que operação isso aconteceu."
    end
  end

  def describe(%{redeliveries: n, effects: 1}) when n > 0,
    do:
      "Houve mais de uma entrega. Apenas uma tentativa chegou ao efeito, por isso o trabalho foi aplicado uma vez."

  def describe(%{effects: 1, profile: :kafka, retained: 1}),
    do:
      "O consumidor aplicou o efeito uma vez. O registro continua na partição e a posição do grupo aparece no rodapé."

  def describe(%{effects: 1, profile: :kafka, retained: 0}),
    do:
      "O consumidor aplicou o efeito uma vez. A retenção da partição expirou e o registro saiu do log."

  def describe(%{effects: 1, profile: :mongo, retained: 1}),
    do:
      "O observador aplicou a mudança uma vez. O histórico da escrita continua no oplog dentro da janela simulada."

  def describe(%{effects: 1, profile: :mongo, retained: 0}),
    do: "O observador aplicou a mudança uma vez. A escrita saiu da janela do oplog."

  def describe(%{effects: 1, profile: :redis}),
    do:
      "O push alcançou o assinante conectado e o efeito ocorreu uma vez. O canal não oferece checkpoint."

  def describe(%{effects: 1} = v) do
    if observed?(v, :ack),
      do: "O consumidor aplicou o efeito uma vez e confirmou a entrega. A mensagem saiu da fila.",
      else: "O efeito foi aplicado uma vez. Consulte a última operação para conferir o progresso."
  end

  def describe(_),
    do:
      "O efeito ainda não ocorreu. Verifique o ponto de retomada, a cópia local e os eventos registrados."

  defp observed?(v, kind), do: Enum.any?(v.events, &(&1.kind == kind))
end
