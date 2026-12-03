defmodule BackendAtlasWeb.Studies.Kafka do
  @moduledoc "Material de estudo para a integração Kafka."
  alias BackendAtlas.Ingestion.Kafka.{Consumer, Publisher}

  @code (for {file, label} <- [
               {"consumer", "Broadway consumer"},
               {"publisher", "Keyed publisher"},
               {"client", "brod client and write acknowledgement"},
               {"acknowledger", "Offset acknowledger"}
             ] do
           path = Path.expand("../../backend_atlas/ingestion/kafka/#{file}.ex", __DIR__)
           @external_resource path
           {label, File.read!(path)}
         end)

  def details do
    %{
      title: "Kafka",
      slug: "kafka",
      icon: :partition,
      description:
        "Consume a partitioned log, persist a batch and follow the offsets committed by the consumer group.",
      path: "/labs/mensageria/brokers/broadway/kafka",
      external_url: System.get_env("ATLAS_KAFKA_STUDY_URL"),
      source: :kafka,
      consumer: Consumer,
      publisher: Publisher,
      code: @code,
      hint:
        "O grupo distribui três partições entre os consumidores. Cada lote reúne registros da mesma partição. O acknowledger só libera offsets com decisão persistida.",
      crash:
        "Quando o grupo retoma a partição antes de confirmar o offset, ele pode reler a reserva. A chave de negócio encontra o registro anterior e evita reservar as unidades novamente.",
      position_key: "partition",
      position_label: "Partition",
      console_url: "http://127.0.0.1:18080/ui/clusters/atlas/consumer-groups/atlas-reservas-v1",
      console_label: "Open Kafka consumer group"
    }
  end
end
