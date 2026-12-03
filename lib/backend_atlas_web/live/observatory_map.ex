defmodule BackendAtlasWeb.ObservatoryMap do
  @moduledoc "Desenha a trilha de cada entrega observada e a atribuição corrente dos leitores."
  use Phoenix.Component

  @positions %{1 => [34], 2 => [23, 48], 3 => [13, 34, 55], 4 => [9, 26, 43, 60]}
  @hub {135, 34}
  @sink {220, 60}

  attr :row, :map, required: true
  attr :node, :string, required: true
  attr :pulses, :list, required: true

  def pathway(assigns) do
    seats = Enum.zip(assigns.row.readers, Map.fetch!(@positions, length(assigns.row.readers)))
    positions = Map.new(seats, fn {reader, y} -> {reader.id, y} end)

    motion =
      assigns.pulses
      |> Enum.flat_map(&flight(&1, positions))
      |> Enum.group_by(&{&1.type, &1.from, &1.to})
      |> Enum.flat_map(fn {_path, packets} -> Enum.take(packets, -2) end)
      |> Enum.sort_by(& &1.seq)

    assigns =
      assign(assigns,
        seats: seats,
        loss_branches:
          motion
          |> Enum.filter(&(&1.type == :lost and &1.from != @hub))
          |> Enum.map(&elem(&1.from, 1))
          |> Enum.uniq(),
        storage_branch:
          assigns.row.dlq != [] or
            Enum.any?(motion, &(&1.type == :redrive or (&1.from == @hub and &1.to == @sink))),
        motion: motion,
        confirmations:
          Enum.filter(
            assigns.pulses,
            &(endpoint_signal?(&1) and Map.has_key?(positions, &1.reader))
          ),
        channel_delay: Enum.find(assigns.pulses, &(&1.phase == :delay and &1.origin == :channel)),
        positions: positions,
        show_sink:
          assigns.row.dlq != [] or Enum.any?(motion, &(&1.type in [:redrive, :isolate, :lost])),
        seen:
          assigns.row.recent
          |> Enum.reject(&is_nil(&1.id))
          |> Enum.uniq_by(& &1.id)
          |> Enum.take(2)
          |> Enum.reverse()
      )

    ~H"""
    <div class="ob-path">
      <svg
        class="ob-map"
        viewBox={if length(@seats) < 3, do: "0 9 405 57", else: "0 0 405 72"}
        role="img"
        aria-label={description(@row)}
      >
        <path class="ob-wire" d="M16 34H101" />
        <path class="ob-wire-tip" d="m91 31 5 3-5 3" />
        <g :for={{reader, y} <- @seats}>
          <path
            class={["ob-wire", reader.status in [:offline, :unassigned] && "inactive"]}
            d={branch(y)}
          />
          <path class="ob-wire-tip" d={"m293 #{y - 3} 5 3-5 3"} />
          <rect
            class={["ob-seat", "seat-#{reader.status}"]}
            x="303"
            y={y - 7.5}
            width="96"
            height="15"
            rx="2"
          />
          <circle class={"ob-light seat-#{reader.status}"} cx="312" cy={y} r="2.3" />
          <text class="ob-seat-id" x="318" y={y + 4}>L{reader.id}</text>
          <text class="ob-seat-state" x="394" y={y + 4} text-anchor="end">
            {seat_label(reader)}
          </text>
        </g>
        <g class="ob-origin">
          <rect x="5" y="26" width="20" height="16" rx="4" /><path d="m10 30 4 4-4 4m6-1h3" />
        </g>
        <path
          :if={@channel_delay}
          id={"ob-channel-delay-#{@row.id}-#{@channel_delay.seq}"}
          class="ob-endpoint-flash flash-delay"
          d="M174 34h26"
        >
          <title>{@channel_delay.detail}</title>
        </path>
        <rect class="ob-storage" x="102" y="22" width="70" height="24" rx="3" />
        <text class="ob-storage-name" x="137" y="37.7" text-anchor="middle">{@node}</text>
        <rect
          :for={event <- @confirmations}
          id={"ob-highlight-#{@row.id}-#{event.seq}"}
          class={["ob-endpoint-flash", "flash-#{event.phase}"]}
          x="303"
          y={@positions[event.reader] - 7.5}
          width="96"
          height="15"
          rx="3"
        >
          <title>{event.detail}</title>
        </rect>
        <g :if={@show_sink}>
          <path :for={y <- @loss_branches} class="ob-sink-wire" d={"M303 #{y}Q276 #{y} 239 60"} />
          <path :if={@storage_branch} class="ob-sink-wire" d="M139 47 Q144 60 165 60 H198" />
          <text class="ob-sink-name" x="218" y="64" text-anchor="middle">
            {if @row.id in [:sqs, :rabbitmq], do: "DLQ", else: "perda"}
          </text>
        </g>
        <g
          :for={{pulse, i} <- Enum.with_index(@motion)}
          id={"ob-pulse-#{@row.id}-#{pulse.seq}"}
          class={["ob-packet", "journey-#{pulse.type}"]}
          style={motion_style(pulse, i)}
        >
          <rect x={-pulse.width / 2} y="-6" width={pulse.width} height="12" rx="3" /><text
            text-anchor="middle"
            y="2.9"
          >
            {pulse.id}
          </text>
        </g>
      </svg>
      <div class="ob-map-caption">
        <span><b>{@row.queued}</b> em espera · <b>{@row.inflight}</b> em curso</span>
        <span class="ob-seen"><b :for={event <- @seen} title={event.detail}>{event.id}</b></span>
      </div>
    </div>
    """
  end

  defp endpoint_signal?(%{phase: :delay, origin: origin}), do: origin == :reader
  defp endpoint_signal?(event), do: event.phase in [:ack, :effect, :failure]

  defp branch(y), do: "M172 34H184C216 34 228 #{y} 252 #{y}H302"
  defp seat_label(%{status: :offline}), do: "offline"
  defp seat_label(%{status: :unassigned}), do: "sem P."
  defp seat_label(%{message: message}) when is_binary(message), do: message
  defp seat_label(%{partitions: [p]}), do: "P#{p} livre"
  defp seat_label(%{partitions: [a, b]}), do: "P#{a}·P#{b}"
  defp seat_label(%{partitions: [_, _, _ | _] = parts}), do: "#{length(parts)} part."
  defp seat_label(_), do: "livre"

  defp seat_description(%{status: :unassigned}), do: "sem atribuição de partição"

  defp seat_description(%{partitions: [_ | _] = partitions} = reader) do
    assignment = Enum.map_join(partitions, ", ", &"P#{&1}")
    "#{seat_label(reader)}, atribuição #{assignment}"
  end

  defp seat_description(reader), do: seat_label(reader)

  defp description(row) do
    seats = Enum.map_join(row.readers, ", ", &"L#{&1.id} #{seat_description(&1)}")
    "#{row.name}. #{row.queued} em espera. Leitores: #{seats}."
  end

  defp flight(%{id: nil}, _), do: []

  defp flight(event, positions) do
    y = Map.get(positions, event.reader, 34)

    case route(event.phase, event.origin, y) do
      nil ->
        []

      {from, bend, to} ->
        [
          %{
            seq: event.seq,
            id: event.id,
            type: event.phase,
            from: from,
            bend: bend,
            to: to,
            width: max(34, String.length(event.id) * 7 + 4)
          }
        ]
    end
  end

  defp route(:publish, _, _), do: {{17, 34}, {70, 34}, @hub}
  defp route(:deliver, _, y), do: {@hub, {200, 34}, {327, y}}
  defp route(:isolate, _, _), do: {@hub, {157, 55}, @sink}
  defp route(:redrive, _, _), do: {@sink, {157, 55}, @hub}
  defp route(:lost, :channel, _), do: {@hub, {157, 55}, @sink}
  defp route(:lost, _, y), do: {{328, y}, {290, y}, @sink}
  defp route(_, _, _), do: nil

  defp motion_style(%{from: {x0, y0}, bend: {x1, y1}, to: {x2, y2}, type: type}, i) do
    delay = Enum.at([0, 0.11, 0.26, 0.32], rem(i, 4))
    duration = if type == :deliver, do: 0.58, else: 0.44

    "--x0:#{x0}px;--y0:#{y0}px;--x1:#{x1}px;--y1:#{y1}px;--x2:#{x2}px;--y2:#{y2}px;--delay:calc(var(--ob-cadence) * #{delay});--duration:calc(var(--ob-cadence) * #{duration})"
  end
end
