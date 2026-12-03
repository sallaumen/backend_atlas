defmodule BackendAtlas.Capacity.ProtocolSample do
  @moduledoc """
  Três contagens por protocolo para uma janela fechada da bancada. Cada série
  conserva a sua unidade. A sonda de SQS mede somente seus IDs amostrados.
  """
  alias BackendAtlas.Capacity.MongoLab.Collection

  @fields %{
    kafka: ["IDs aceitos", "IDs lidos", "IDs recusados"],
    rabbitmq: ["Envelopes admitidos", "Efeitos aplicados", "Reentregas"],
    sqs: ["IDs amostrados", "Recepções", "Efeitos da sonda"],
    mongo: ["Efeitos nos cursores", "Efeitos repetidos", "Execuções evitadas"],
    redis: ["Notificações recebidas", "Notificações processadas", "IDs ausentes por assinante"]
  }
  def labels(service), do: Map.fetch!(@fields, service)

  def counts(:kafka, room, _before) do
    row = Enum.find(room.rows, &(&1.id == :kafka))
    {row.admitted, row.consumed, row.rejected}
  end

  def counts(:rabbitmq, room, _before) do
    w = room.studies.rabbitmq.window
    {w.admitted, w.effects, w.redelivered}
  end

  def counts(:sqs, room, _before) do
    events = room.studies.sqs.recent |> Enum.take_while(&(&1.second == room.second))

    {Enum.count(events, &(&1.event in [:enqueue, :sns_dlq])),
     Enum.count(events, &(&1.event == :receive)),
     Enum.count(events, &(&1.event in [:deleted, :stale]))}
  end

  def counts(:mongo, room, before) do
    cursors = room.studies.mongo.cursors
    old = before.mongo.cursors

    {difference(cursors, old, :effects), difference(cursors, old, :duplicates),
     difference(cursors, old, :prevented)}
  end

  def counts(:redis, room, before) do
    clients = room.studies.redis.clients

    {Enum.sum_by(clients, fn {_, c} -> c.last_received end),
     Enum.sum_by(clients, fn {_, c} -> c.last_handled end),
     difference(clients, before.redis.clients, :missed)}
  end

  defp difference(current, previous, key) do
    Enum.sum_by(current, fn {id, item} ->
      max(0, Map.get(item, key, 0) - Map.get(Map.get(previous, id, %{}), key, 0))
    end)
  end

  def configuration(service, room) do
    common = Map.take(room, [:producer_rate, :arrival_pattern, :workers, :consumer_rate, :online])
    Map.merge(common, specifics(service, room))
  end

  defp specifics(:kafka, r),
    do:
      Map.take(r, [
        :partitions,
        :brokers,
        :replication_factor,
        :min_isr,
        :offline_brokers,
        :routing,
        :fetch_kib,
        :catchup_rate
      ])

  defp specifics(:rabbitmq, r) do
    lab = r.studies.rabbitmq

    lab
    |> Map.take([:mode, :prefetch, :hold, :idempotent, :replicas])
    |> Map.put(:channels, Map.new(lab.readers, fn {id, c} -> {id, c.connected} end))
    |> Map.put(:reader_rates, Map.new(lab.readers, fn {id, c} -> {id, c[:rate_override]} end))
  end

  defp specifics(:sqs, r),
    do:
      Map.take(r.studies.sqs, [
        :handler,
        :subscription,
        :visibility,
        :work,
        :max_receives,
        :heartbeat
      ])

  defp specifics(:mongo, r) do
    lab = r.studies.mongo

    %{
      limit: lab.limit,
      collection_generation: Collection.current(lab).generation,
      cursors: Map.new(lab.cursors, fn {id, c} -> {id, {c.enabled, c[:deduplicate]}} end)
    }
  end

  defp specifics(:redis, r),
    do: %{
      subscriptions:
        Map.new(r.studies.redis.clients, fn {id, c} -> {id, {c.connected, c.mode}} end)
    }
end
