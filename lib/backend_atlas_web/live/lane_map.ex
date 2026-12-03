defmodule BackendAtlasWeb.LaneMap do
  @moduledoc false
  use Phoenix.Component

  alias BackendAtlas.Messaging.State
  import BackendAtlasWeb.LaneGlyph

  @nodes %{
    sqs: [
      {48, :producer, "Produtor"},
      {178, :topic, "Tópico SNS"},
      {316, :queue, "Fila SQS"},
      {452, :consumer, "Consumidor"}
    ],
    rabbitmq: [
      {48, :producer, "Produtor"},
      {178, :exchange, "Exchange"},
      {316, :queue, "Fila"},
      {452, :consumer, "Consumidor"}
    ],
    kafka: [
      {48, :producer, "Produtor"},
      {250, :partition, "Partição 0"},
      {452, :consumer, "Consumidor"}
    ],
    mongo: [{48, :database, "Coleção"}, {250, :stream, "Oplog"}, {452, :consumer, "Observador"}],
    redis: [
      {48, :producer, "Publicador"},
      {250, :channel, "Canal"},
      {452, :consumer, "Assinante"}
    ]
  }
  @data_kinds [
    :stored,
    :delivery,
    :redelivery,
    :missed,
    :ack,
    :effect,
    :duplicate,
    :suppressed,
    :failed,
    :expired,
    :dead_letter,
    :redrive
  ]
  @checkpoint_names %{sqs: "DELETE", rabbitmq: "ACK", kafka: "COMMIT", mongo: "TOKEN"}

  attr :lane, :map, required: true
  attr :side, :atom, required: true
  attr :focus, :map, default: nil
  attr :animate, :boolean, default: true

  def canvas(assigns) do
    lane = assigns.lane
    nodes = Map.fetch!(@nodes, lane.profile)
    events = Map.get(lane, :transition, [])
    trace = packet_traces(lane, nodes, events)

    dlq =
      lane.dlq_enabled or lane.dead_letters > 0 or
        Enum.any?(trace, &(&1.y == 141 or &1.end_y == 141))

    assigns =
      assigns
      |> assign(:nodes, nodes)
      |> assign(:wires, Enum.zip(nodes, tl(nodes)))
      |> assign(:trace, trace)
      |> assign(:arrivals, arrivals(events))
      |> assign(
        :link_changed,
        Enum.any?(events, &(&1.kind in [:connect, :disconnect, :bind, :unbind]))
      )
      |> assign(:dlq, dlq)
      |> assign(:storage_x, elem(Enum.at(nodes, -2), 0))
      |> assign(:motion_key, "#{lane.profile}-#{length(lane.events)}")

    ~H"""
    <div class="signal-canvas">
      <svg
        class={["signal-map", @dlq && "has-dlq"]}
        viewBox={if @dlq, do: "0 0 500 164", else: "0 0 500 119"}
        role="img"
        aria-label={map_description(@nodes, @lane, @focus)}
      >
        <g
          :for={{{ax, _, _}, {bx, type, _}} <- @wires}
          class={[
            "signal-edge",
            broken?(type, @lane) && "is-open",
            @animate && @link_changed && type in [:consumer, :queue] && "link-change"
          ]}
        >
          <path d={"M#{ax + 30} 62 H#{bx - 31}"} />
          <path :if={!broken?(type, @lane)} class="edge-chevron" d={"m#{bx - 39} 58 6 4-6 4"} />
          <g
            :if={broken?(type, @lane)}
            transform={"translate(#{div(ax + bx, 2)},62)"}
            class="edge-break"
          >
            <rect x="-8" y="-8" width="16" height="16" rx="8" /><path d="m-3 3 6-6" />
          </g>
        </g>
        <g :if={@dlq} class="dlq-branch">
          <path d={"M#{@storage_x + 22} 77 Q#{@storage_x + 48} 85 #{@storage_x + 48} 106 V132 Q#{@storage_x + 48} 141 #{@storage_x + 37} 141 H#{@storage_x + 23}"} />
          <rect x={@storage_x - 64} y="128" width="94" height="25" rx="5" />
          <text x={@storage_x - 17} y="145" text-anchor="middle">DLQ · {@lane.dead_letters}</text>
          <text
            :if={@focus && @focus.dead_letter}
            class="dlq-focus"
            x={@storage_x - 73}
            y="145"
            text-anchor="end"
          >
            {@focus.label}
          </text>
        </g>
        <g
          :for={{x, type, name} <- @nodes}
          transform={"translate(#{x},62)"}
          class={[
            "signal-node",
            "station-#{type}",
            type in [:producer, :consumer, :database] && "terminal-node",
            type == :consumer && !@lane.online && "is-offline"
          ]}
        >
          <.glyph type={if type == :consumer and !@lane.online, do: :offline, else: type} />
          <text class="signal-name" y="45" text-anchor="middle">{name}</text>
          <g
            :if={chip = chip(type, @focus)}
            id={"chip-#{@side}-#{type}-#{@motion_key}"}
            class={[
              "node-id",
              chip.tone,
              @animate && arrives?(type, @focus, @arrivals) && "chip-arrives"
            ]}
            transform="translate(0,-42)"
          >
            <path d="M0 8v6" />
            <rect x="-24" y="-8" width="48" height="16" rx="4" />
            <text y="3.6" text-anchor="middle">{chip.label}</text>
          </g>
        </g>
        <g
          :if={@animate and @trace != []}
          id={"signals-#{@side}-#{@motion_key}"}
          class="signal-transitions"
          aria-hidden="true"
        >
          <g
            :for={{trace, index} <- Enum.with_index(@trace)}
            class={["flying-signal", "token-#{trace.tone}"]}
            style={trace_style(trace, index, length(@trace))}
          >
            <rect x="-23" y="-8" width="46" height="16" rx="5" /><text y="3.6" text-anchor="middle">
              {trace.tag}
            </text>
          </g>
        </g>
      </svg>
      <div class="graph-counters" aria-label="Mensagens por estado">
        <span><b>{@lane.published}</b> {inflect(@lane.published, "publicada")}</span>
        <span><b>{@lane.retained}</b> {inflect(@lane.retained, "retida")}</span>
        <span><b>{@lane.pending}</b> {inflect(@lane.pending, "pendente")}</span>
        <span><b>{@lane.inflight}</b> {inflight_label(@lane)}</span>
      </div>
    </div>
    """
  end

  defp arrivals(events) do
    for event <- events,
        event.message_id != nil,
        into: MapSet.new(),
        do: {event.kind, event.message_id}
  end

  defp arrives?(type, %{id: id}, arrivals) when type in [:partition, :stream, :queue],
    do: MapSet.member?(arrivals, {:stored, id}) or MapSet.member?(arrivals, {:redrive, id})

  defp arrives?(:consumer, %{id: id}, arrivals),
    do: MapSet.member?(arrivals, {:delivery, id}) or MapSet.member?(arrivals, {:redelivery, id})

  defp arrives?(_, %{id: id}, arrivals), do: MapSet.member?(arrivals, {:missed, id})

  defp chip(_, nil), do: nil

  defp chip(type, %{missed: true, deliveries: 0} = msg) when type in [:channel, :exchange],
    do: %{label: "× " <> msg.label, tone: "discarded"}

  defp chip(:consumer, %{local: local} = msg) when local != :none,
    do: %{label: msg.label, tone: "at-client"}

  defp chip(type, %{stored: true} = msg) when type in [:stream, :partition, :queue],
    do: %{label: msg.label, tone: "at-service"}

  defp chip(_, _), do: nil

  defp broken?(:consumer, lane), do: !lane.online or lane.blocked
  defp broken?(:queue, lane), do: !lane.bound
  defp broken?(_, _lane), do: false

  defp map_description(nodes, lane, message) do
    chain = Enum.map_join(nodes, " → ", &elem(&1, 2))
    connection = if lane.online, do: "conectado", else: "desconectado"
    focus = if message, do: " ID observado: #{message.label}.", else: ""
    "#{chain}. Consumidor #{connection}.#{focus}"
  end

  defp packet_traces(lane, nodes, events) do
    points = %{
      from: elem(hd(nodes), 0),
      first: elem(Enum.at(nodes, 1), 0),
      store: elem(Enum.at(nodes, -2), 0),
      client: elem(List.last(nodes), 0),
      dlq_history: dlq_history(lane.events)
    }

    events
    |> Enum.filter(&(&1.kind in @data_kinds))
    |> Enum.map(&trace(&1, lane.profile, points))
    |> Enum.chunk_by(&Map.delete(&1, :tag))
    |> Enum.map(&batch/1)
  end

  defp batch([one]), do: one
  defp batch([first | _] = traces), do: %{first | tag: "×#{length(traces)}"}

  defp dlq_history(events) do
    Enum.reduce(events, MapSet.new(), fn
      %{kind: :dead_letter, message_id: id}, ids -> MapSet.put(ids, id)
      %{kind: :redrive, message_id: id}, ids -> MapSet.delete(ids, id)
      _, ids -> ids
    end)
  end

  defp trace(%{kind: :stored} = e, _, p), do: packet(e, {p.from, 61}, {p.store, 61})
  defp trace(%{kind: :delivery} = e, :redis, p), do: packet(e, {p.from, 61}, {p.client, 61})

  defp trace(%{kind: k} = e, _, p) when k in [:delivery, :redelivery],
    do: packet(e, {p.store, 61}, {p.client, 61})

  defp trace(%{kind: :missed} = e, _, p), do: packet(e, {p.from, 61}, {p.first, 39}, "loss")

  defp trace(%{kind: :ack}, profile, p) when profile in [:sqs, :rabbitmq],
    do: mark(@checkpoint_names[profile], {p.client, 57}, {p.store, 57}, "return")

  # A group commit and a resume token update progress. They never travel into the data log.
  defp trace(%{kind: :ack}, profile, p),
    do: mark(@checkpoint_names[profile], {p.client, 57}, {p.client, 25}, "return")

  defp trace(%{kind: :expired} = e, _, p) do
    if MapSet.member?(p.dlq_history, e.message_id),
      do: packet(e, {p.store - 17, 141}, {p.store - 86, 141}, "loss"),
      else: packet(e, {p.store, 54}, {p.store, 22}, "loss")
  end

  defp trace(%{kind: :dead_letter} = e, _, p),
    do: packet(e, {p.store, 69}, {p.store - 17, 141}, "retry", {p.store + 47, 110})

  defp trace(%{kind: :redrive} = e, :rabbitmq, p),
    do: packet(e, {p.store - 17, 141}, {p.store, 61}, "retry", {p.first, 61})

  defp trace(%{kind: :redrive} = e, _, p),
    do: packet(e, {p.store - 17, 141}, {p.store, 61}, "retry", {p.store + 47, 110})

  defp trace(%{kind: :failed}, _, p), do: mark("ERRO", {p.client, 61}, {p.client, 30}, "loss")

  defp trace(%{kind: :suppressed}, _, p),
    do: mark("CHAVE", {p.client, 61}, {p.client, 28}, "return")

  defp trace(%{kind: kind}, _, p) when kind in [:effect, :duplicate],
    do: mark("EFEITO", {p.client, 61}, {p.client, 28}, "return")

  defp packet(event, start, finish, tone \\ "data", via \\ nil) do
    mark(State.label(event.message_id), start, finish, tone, via)
  end

  defp mark(tag, {x, y}, {end_x, end_y}, tone, via \\ nil),
    do: %{tag: tag, x: x, y: y, end_x: end_x, end_y: end_y, via: via, tone: tone}

  defp trace_style(t, index, total) do
    {via_x, via_y} = t.via || {div(t.x + t.end_x, 2), div(t.y + t.end_y, 2)}

    "--x0:#{t.x}px;--y0:#{t.y}px;--x1:#{t.end_x}px;--y1:#{t.end_y}px;" <>
      "--xm:#{via_x}px;--ym:#{via_y}px;--phase:#{index / total};--duration:#{1 / total}"
  end

  defp inflight_label(%{profile: :sqs, inflight: 1}), do: "invisível"
  defp inflight_label(%{profile: :sqs}), do: "invisíveis"
  defp inflight_label(%{profile: :rabbitmq}), do: "sem ACK"
  defp inflight_label(_), do: "no handler"
  defp inflect(1, singular), do: singular
  defp inflect(_, singular), do: singular <> "s"
end
