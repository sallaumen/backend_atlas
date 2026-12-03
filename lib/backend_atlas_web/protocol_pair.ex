defmodule BackendAtlasWeb.ProtocolPair do
  @moduledoc """
  Dois perfis distintos observam o mesmo retrato da sala. As intervenções
  endereçam um recurso e um estado desejado. Um evento antigo de outro
  perfil ou lado não atua sobre o perfil que assumiu seu lugar.
  """
  alias BackendAtlas.Capacity.RabbitLab
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlasWeb.{LabNavigation, ProtocolReading}

  @profiles %{
    "sqs" => :sqs,
    "rabbitmq" => :rabbitmq,
    "kafka" => :kafka,
    "mongo" => :mongo,
    "redis" => :redis
  }
  @sides %{"a" => :a, "b" => :b}
  @default %{a: :rabbitmq, b: :kafka}

  def default, do: @default

  def from_params(params, previous \\ @default) do
    left = @profiles[params["a"]] || previous.a
    right = @profiles[params["b"]] || previous.b
    if left == right, do: %{a: left, b: other_than(left, previous)}, else: %{a: left, b: right}
  end

  defp other_than(profile, previous),
    do: Enum.find([previous.a, previous.b, :rabbitmq, :kafka], &(&1 != profile))

  def select(pair, side, name) when is_map_key(@sides, side) and is_map_key(@profiles, name) do
    chosen = @profiles[name]
    key = @sides[side]
    peer = if key == :a, do: :b, else: :a
    if pair[peer] == chosen, do: %{a: pair.b, b: pair.a}, else: Map.put(pair, key, chosen)
  end

  def select(pair, _, _), do: pair

  def path(pair), do: LabNavigation.path(:protocols) <> "&a=#{pair.a}&b=#{pair.b}"

  def panels(room, pair) do
    readings = ProtocolReading.all(room)

    Enum.map([:a, :b], fn side ->
      service = pair[side]
      reading = readings[service]
      state = get_in(room, [:studies, service])

      {group, controls, extras} =
        if reading, do: controls(service, state, room), else: {nil, [], []}

      %{
        side: side,
        service: service,
        name: Catalog.profile(service).name,
        reading: reading,
        controls: controls,
        group: group,
        extras: extras
      }
    end)
  end

  @doc "Valida o alvo na atribuição corrente e identifica uma alteração idempotente."
  def action(room, pair, %{"side" => side, "service" => service, "target" => target, "set" => set})
      when is_map_key(@sides, side) and is_map_key(@profiles, service) and set in ["on", "off"] do
    profile = @profiles[service]

    with true <- pair[@sides[side]] == profile,
         %{controls: controls} <- Enum.find(panels(room, pair), &(&1.side == @sides[side])),
         %{} = action <- Enum.find(controls, &(&1.key == target)) do
      {:ok, if(set == "on", do: action.enable, else: action.disable)}
    else
      _ -> :ignore
    end
  end

  def action(_, _, _), do: :ignore

  defp controls(:kafka, _, room) do
    buttons =
      Enum.map(room.kafka_brokers, fn b ->
        leads =
          if b.partitions == [],
            do: "Sem liderança",
            else: "Líder de " <> Enum.map_join(b.partitions, ", ", &"P#{&1}")

        resource(
          "broker-#{b.id}",
          "Broker B#{b.id}",
          Map.get(b, :online, true),
          leads,
          {{"Religar", "Ligado"}, {"Desligar", "Desligado"}},
          {:room, {:broker_online, b.id, true}},
          {:room, {:broker_online, b.id, false}}
        )
      end)

    p = room.kafka_partitions

    {"Brokers do tópico", buttons,
     [
       {"Aceitos no log", Enum.sum_by(p, & &1.arrived), "último segundo", :admitted},
       {"Offsets lidos", Enum.sum_by(p, & &1.consumed), "último segundo", :consumed},
       {"Lag do grupo", Enum.sum_by(p, & &1.backlog), "IDs aguardando", :lag}
     ]}
  end

  defp controls(:rabbitmq, lab, _) do
    reading = RabbitLab.view(lab)

    buttons =
      Enum.map(reading.readers, fn r ->
        resource(
          "channel-#{r.id}",
          "Canal C#{r.id}",
          r.connected,
          "#{r.unacked} sem ACK",
          {{"Reabrir", "Aberto"}, {"Fechar", "Fechado"}},
          {:study, :rabbitmq, {:connection, r.id, true}},
          {:study, :rabbitmq, {:connection, r.id, false}}
        )
      end)

    observed = lab.second > lab.since

    {"Canais dos consumidores", buttons,
     [
       {"Entregas", if(observed, do: lab.window.delivered), "último segundo", :delivered},
       {"Reentregas", if(observed, do: lab.window.redelivered), "incluídas nas entregas",
        :redelivered},
       {"Efeitos", if(observed, do: lab.window.effects), "último segundo", :effects}
     ]}
  end

  defp controls(:sqs, lab, _) do
    buttons = [
      resource(
        "policy",
        "Entrega SNS",
        lab.subscription == :allowed,
        "Permissão da assinatura",
        {{"Permitir", "Permitida"}, {"Negar", "Negada"}},
        {:study, :sqs, {:subscription, :allowed}},
        {:study, :sqs, {:subscription, :denied}}
      ),
      resource(
        "handler",
        "Handler",
        lab.handler == :healthy,
        "Processamento da cópia",
        {{"Reparar", "Saudável"}, {"Fazer falhar", "Com falha"}},
        {:study, :sqs, {:handler, :healthy}},
        {:study, :sqs, {:handler, :broken}}
      )
    ]

    {"Políticas da sonda", buttons,
     [
       {"DLQ da assinatura", lab.sns_dlq, "amostras acumuladas", :sns_dlq},
       {"DLQ da fila", lab.sqs_dlq, "amostras acumuladas", :sqs_dlq}
     ]}
  end

  defp controls(:mongo, lab, _) do
    buttons =
      for {id, c} <- Enum.sort(lab.cursors), c.status != :lost do
        resource(
          "cursor-#{id}",
          "Cursor #{id}",
          c.enabled,
          "Checkpoint T#{c.checkpoint}",
          {{"Retomar", "Conectado"}, {"Desconectar", "Desconectado"}},
          {:study, :mongo, {:resume, id}},
          {:study, :mongo, {:pause, id}}
        )
      end

    {"Conexão dos cursores", buttons,
     [
       {"Oplog retido", max(0, lab.head - lab.oldest + 1), "mudanças", :retained},
       {"Histórico insuficiente", Enum.count(lab.cursors, fn {_, c} -> c.status == :lost end),
        "cursores", :lost},
       {"Efeitos", Enum.sum_by(lab.cursors, fn {_, c} -> c.effects end), "nos cursores atuais",
        :effects}
     ]}
  end

  defp controls(:redis, lab, _) do
    buttons =
      for {id, c} <- Enum.sort(lab.clients) do
        resource(
          "client-#{id}",
          "Assinante #{id}",
          c.connected,
          "#{c.pending} no buffer",
          {{"Reconectar", "Conectado"}, {"Desconectar", "Desconectado"}},
          {:study, :redis, {:connected, id, true}},
          {:study, :redis, {:connected, id, false}}
        )
      end

    clients = Map.values(lab.clients)

    {"Conexão dos assinantes", buttons,
     [
       {"Ausências", Enum.sum_by(clients, & &1.missed), "pares ID–assinante", :missed},
       {"Descartes", Enum.sum_by(clients, & &1.discarded), "notificações em buffer", :discarded},
       {"Sobreposições", Enum.sum_by(clients, & &1.overlaps), "canal + padrão", :overlaps}
     ]}
  end

  defp resource(
         key,
         label,
         on,
         note,
         {{enable_verb, enabled}, {disable_verb, disabled}},
         enable,
         disable
       ) do
    %{
      key: key,
      label: label,
      on: on,
      note: note,
      choices: [
        %{set: "on", selected: on, label: if(on, do: enabled, else: enable_verb)},
        %{set: "off", selected: !on, label: if(on, do: disable_verb, else: disabled)}
      ],
      enable: enable,
      disable: disable
    }
  end
end
