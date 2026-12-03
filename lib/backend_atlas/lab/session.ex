defmodule BackendAtlas.Lab.Session do
  @moduledoc """
  Orquestra o experimento A/B. O histórico contém intenções do operador,
  preservadas ao trocar o perfil. Refazer o histórico com outro perfil calcula
  um contrafactual sem transportar estado interno de um serviço para outro.
  """
  alias BackendAtlas.Lab.{Catalog, Replay, Script}
  alias BackendAtlas.Messaging.Engine

  @max_manual 96
  @max_payload 120
  @type entry :: {:guided | :manual, Engine.command() | {:lane_policy, :left | :right, boolean()}}
  @type t :: %__MODULE__{
          left: Catalog.profile_id(),
          right: Catalog.profile_id(),
          scenario: Catalog.scenario_id(),
          journal: [entry()],
          future: [entry()],
          notice: String.t() | nil
        }
  defstruct left: :sqs, right: :redis, scenario: :offline, journal: [], future: [], notice: nil

  @spec new() :: t()
  def new, do: %__MODULE__{}

  @spec dispatch(t(), term()) :: t()
  def dispatch(session, :reset), do: %{session | journal: [], future: [], notice: nil}
  def dispatch(%{future: [_ | _]} = session, :undo), do: session
  def dispatch(%{journal: []} = session, :undo), do: session

  def dispatch(%{journal: [_last | rest]} = session, :undo),
    do: %{session | journal: rest, notice: nil}

  def dispatch(session, :suggest_pair) do
    {a, b} = Catalog.pair(session.scenario)
    %{session | left: a, right: b, notice: nil}
  end

  def dispatch(session, {:profile, side, profile}) when side in [:left, :right] do
    if Enum.any?(Catalog.profiles(), &(&1.id == profile)) do
      session |> Map.replace!(side, profile) |> Map.replace!(:notice, nil)
    else
      session
    end
  end

  def dispatch(session, {:scenario, scenario}) do
    if Enum.any?(Catalog.scenarios(), &(&1.id == scenario)),
      do: %{session | scenario: scenario, journal: [], future: [], notice: nil},
      else: session
  end

  def dispatch(session, {:seek, position}) when is_integer(position) do
    {past, future} = session |> timeline() |> Enum.split(max(position, 0))
    %{session | journal: Enum.reverse(past), future: future, notice: nil}
  end

  def dispatch(session, :latest),
    do: %{
      session
      | journal: Enum.reverse(session.future, session.journal),
        future: [],
        notice: nil
    }

  def dispatch(%{future: [entry | tail]} = session, :next),
    do: %{session | journal: [entry | session.journal], future: tail, notice: nil}

  def dispatch(session, :next) do
    commands = Script.commands(session.scenario)

    case Enum.at(commands, guided_steps(session)) do
      nil -> session
      command -> record(session, :guided, command)
    end
  end

  def dispatch(session, {:manual, {:publish, payload}}) when is_binary(payload) do
    payload = String.trim(payload)

    if String.valid?(payload) and String.length(payload) in 1..@max_payload,
      do: manual(session, {:publish, payload}),
      else: %{session | notice: "Use um nome de evento entre 1 e #{@max_payload} caracteres."}
  end

  def dispatch(session, {:manual, {:lane_policy, side, enabled} = command})
      when side in [:left, :right] and is_boolean(enabled), do: manual(session, command)

  def dispatch(session, {:manual, command}) do
    if Script.manual?(command), do: manual(session, command), else: session
  end

  def dispatch(session, _), do: session

  defp manual(session, command) do
    if Enum.count(session.journal, &(elem(&1, 0) == :manual)) < @max_manual,
      do: record(session, :manual, command),
      else: %{
        session
        | notice: "Limite de #{@max_manual} ações manuais. Desfaça uma ação ou reinicie o ensaio."
      }
  end

  defp record(session, source, command),
    do: %{session | journal: [{source, command} | session.journal], future: [], notice: nil}

  defp timeline(session), do: Enum.reverse(session.journal, session.future)

  defp guided_steps(session), do: Enum.count(session.journal, &(elem(&1, 0) == :guided))

  @doc "Formato versionado do histórico por aba. Guarda intenções, nunca estado interno do serviço."
  @spec dump(t()) :: map()
  def dump(session) do
    %{
      "version" => 1,
      "left" => Atom.to_string(session.left),
      "right" => Atom.to_string(session.right),
      "scenario" => Atom.to_string(session.scenario),
      "position" => length(session.journal),
      "actions" => Enum.map(timeline(session), &encode/1)
    }
  end

  defp encode({:guided, _command}), do: "next"
  defp encode({:manual, {:publish, payload}}), do: %{"publish" => payload}

  defp encode({:manual, {:lane_policy, side, enabled}}),
    do: %{"lane" => Atom.to_string(side), "idempotent" => enabled}

  defp encode({:manual, command}), do: Atom.to_string(command)

  @spec restore(term()) :: t()
  def restore(
        %{
          "version" => 1,
          "left" => left,
          "right" => right,
          "scenario" => scenario,
          "actions" => actions
        } = snapshot
      )
      when is_list(actions) and length(actions) <= @max_manual + 32 do
    with %{id: a} <- find_id(Catalog.profiles(), left),
         %{id: b} <- find_id(Catalog.profiles(), right),
         %{id: s} <- find_id(Catalog.scenarios(), scenario) do
      session =
        Enum.reduce_while(actions, %__MODULE__{left: a, right: b, scenario: s}, &restore_action/2)

      case Map.get(snapshot, "position") do
        position when is_integer(position) -> dispatch(session, {:seek, position})
        _ -> session
      end
    else
      _ -> new()
    end
  end

  def restore(_), do: new()

  defp find_id(items, value), do: Enum.find(items, &(Atom.to_string(&1.id) == value))

  defp restore_action(action, session) do
    candidate =
      case action do
        "next" ->
          dispatch(session, :next)

        %{"publish" => payload} when is_binary(payload) ->
          dispatch(session, {:manual, {:publish, payload}})

        %{"lane" => side, "idempotent" => enabled}
        when side in ["left", "right"] and is_boolean(enabled) ->
          dispatch(
            session,
            {:manual, {:lane_policy, if(side == "left", do: :left, else: :right), enabled}}
          )

        name when is_binary(name) ->
          dispatch(session, {:manual, Script.parse(name)})

        _ ->
          session
      end

    if candidate.journal == session.journal, do: {:halt, new()}, else: {:cont, candidate}
  end

  @spec view(t()) :: map()
  def view(session) do
    scenario = Enum.find(Catalog.scenarios(), &(&1.id == session.scenario))
    entries = Enum.reverse(session.journal)
    history = Enum.map(entries, fn {_, command} -> Script.label(command) end)

    full_history =
      history ++ Enum.map(session.future, fn {_, command} -> Script.label(command) end)

    steps = session.scenario |> Script.commands() |> Enum.map(&Script.label/1)
    step = guided_steps(session)

    replay =
      Replay.compare(session.left, session.right, entries ++ session.future, length(entries))

    Map.merge(replay, %{
      suggested_pair: suggested_pair(session),
      scenario: session.scenario,
      step: step,
      steps: steps,
      title: scenario.title,
      description: scenario.description,
      history: history,
      full_history: full_history,
      position: length(history),
      total: length(full_history),
      next_label: next_label(session.future, steps, step),
      complete: step == length(steps) and session.future == [],
      last: session.notice || List.last(history),
      notice: session.notice
    })
  end

  defp suggested_pair(session) do
    {a, b} = Catalog.pair(session.scenario)

    if {a, b} != {session.left, session.right} do
      if a == b,
        do: "#{Catalog.profile(a).short} nos dois lados",
        else: "#{Catalog.profile(a).short} × #{Catalog.profile(b).short}"
    end
  end

  defp next_label([{_, command} | _], _, _), do: Script.label(command)
  defp next_label([], steps, step), do: Enum.at(steps, step)
end
