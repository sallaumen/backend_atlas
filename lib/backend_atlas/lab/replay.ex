defmodule BackendAtlas.Lab.Replay do
  @moduledoc """
  Reconstitui duas execuções da mesma sequência. Cada quadro reúne apenas as
  observações emitidas por aquele comando, inclusive as que compartilham um tick.
  """
  alias BackendAtlas.Lab.{Finding, OutcomeDifference, Script}
  alias BackendAtlas.Messaging.Engine

  def compare(left, right, entries), do: compare(left, right, entries, length(entries))

  def compare(left_profile, right_profile, entries, position) do
    origin = {Engine.new(left_profile), Engine.new(right_profile)}

    {frames, {_, selected, differences}} =
      entries
      |> Enum.with_index(1)
      |> Enum.map_reduce({origin, origin, %{}}, fn {{source, command}, index},
                                                   {before, selected, found} ->
        {a, b} = before
        left = apply_to_lane(a, command, :left)
        right = apply_to_lane(b, command, :right)

        frame = %{
          position: index,
          source: source,
          label: Script.label(command),
          left: emitted(left.events, a.events, []),
          right: emitted(right.events, b.events, [])
        }

        after_command = {left, right}
        selected = if index == position, do: after_command, else: selected
        {frame, {after_command, selected, OutcomeDifference.observe(found, left, right, frame)}}
      end)

    {a, b} = selected
    visible = Enum.take(frames, position)
    left = Engine.view(a)
    right = Engine.view(b)

    %{
      left: lane(left, visible, :left),
      right: lane(right, visible, :right),
      findings: %{left: Finding.describe(left), right: Finding.describe(right)},
      frames: visible,
      recorded_frames: frames,
      differences: differences
    }
  end

  defp lane(view, frames, side) do
    positions = Enum.flat_map(frames, &List.duplicate(&1.position, length(Map.fetch!(&1, side))))

    transition =
      case List.last(frames) do
        nil -> []
        frame -> Map.fetch!(frame, side)
      end

    Map.merge(view, %{event_positions: positions, transition: transition})
  end

  defp apply_to_lane(state, {:lane_policy, side, enabled}, side),
    do: Engine.step(state, if(enabled, do: :idempotent, else: :non_idempotent))

  defp apply_to_lane(state, {:lane_policy, _other_side, _enabled}, _side), do: state
  defp apply_to_lane(state, command, _side), do: Engine.step(state, command)

  # State.note prepends to the immutable log. Its existing tail is the boundary.
  defp emitted(tail, tail, acc), do: acc
  defp emitted([event | rest], tail, acc), do: emitted(rest, tail, [event | acc])
end
