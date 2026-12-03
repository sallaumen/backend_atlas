defmodule BackendAtlasWeb.Studies.RabbitMQ do
  @moduledoc "Material de estudo para a integração RabbitMQ."
  alias BackendAtlas.Ingestion.RabbitMQ.{Consumer, Publisher}

  @code (for {file, label} <- [
               {"consumer", "Broadway consumer"},
               {"publisher", "Publisher and topology"},
               {"client", "AMQP channel and publisher confirms"}
             ] do
           path = Path.expand("../../backend_atlas/ingestion/rabbitmq/#{file}.ex", __DIR__)
           @external_resource path
           {label, File.read!(path)}
         end)

  def details do
    %{
      title: "RabbitMQ",
      slug: "rabbitmq",
      icon: :queue,
      description:
        "Consume a quorum queue, acknowledge committed deliveries and inspect rejected messages in the dead-letter queue.",
      path: "/labs/mensageria/brokers/broadway/rabbitmq",
      external_url: System.get_env("ATLAS_RABBITMQ_STUDY_URL"),
      source: :rabbit,
      consumer: Consumer,
      publisher: Publisher,
      code: @code,
      hint:
        "A assinatura mantém até 24 entregas sem confirmação. Após o commit, Broadway envia ACK das válidas e rejeita as inválidas sem requeue. A fila quorum encaminha essas entregas à DLQ.",
      crash:
        "Quando o canal fecha antes do ACK, a fila pode reentregar a reserva. A chave de negócio encontra o registro anterior e evita reservar as unidades novamente.",
      position_key: nil,
      position_label: nil,
      console_url: "http://127.0.0.1:15672/#/queues/atlas/atlas.reservas.erros",
      console_label: "Open RabbitMQ dead-letter queue"
    }
  end
end
