defmodule BackendAtlas.Capacity.Room do
  @moduledoc """
  Relógio e carga de uma aba. Só avança o modelo quando há uma página
  acompanhando o ensaio. Navegar mantém estado, ritmo e contagens.
  """
  use GenServer, restart: :temporary

  alias BackendAtlas.Capacity.{KafkaIncidents, Model, Recipes, Studies, StudyMeter}
  alias BackendAtlas.Runtime.RoomCheckpoints

  @idle_ms :timer.minutes(30)
  @period 1_000

  def join(proposed_key) do
    :ok = RoomCheckpoints.ensure_started()
    key = room_key(proposed_key)
    name = {:via, Registry, {BackendAtlas.CapacityRegistry, key}}

    pid =
      case DynamicSupervisor.start_child(BackendAtlas.CapacitySupervisor, {__MODULE__, name}) do
        {:ok, pid} -> pid
        {:error, {:already_started, pid}} -> pid
      end

    {pid, key, GenServer.call(pid, {:join, self()})}
  end

  def start_link({:via, Registry, {_registry, key}} = name),
    do: GenServer.start_link(__MODULE__, key, name: name)

  def control(pid, command), do: GenServer.call(pid, {:control, command})

  def open_study(pid, service), do: GenServer.call(pid, {:open_study, service})
  def open_studies(pid, services), do: GenServer.call(pid, {:open_studies, services})
  def study(pid, service, command), do: GenServer.call(pid, {:study, service, command})

  defp room_key(key) when is_binary(key) and byte_size(key) in 24..48 do
    if Regex.match?(~r/\A[A-Za-z0-9_-]+\z/, key), do: key, else: room_key(nil)
  end

  defp room_key(_), do: :crypto.strong_rand_bytes(18) |> Base.url_encode64(padding: false)

  @impl true
  def init(key) do
    saved =
      RoomCheckpoints.recover(key) ||
        %{model: Model.new(), studies: %{}, running: true, run_id: serial()}

    state = Map.merge(saved, %{room_key: key, watchers: %{}, timer: nil, idle: nil})
    {:ok, save(state)}
  end

  @impl true
  def handle_call({:join, pid}, _from, state) do
    if state.idle, do: Process.cancel_timer(elem(state.idle, 0))
    watchers = Map.put_new_lazy(state.watchers, pid, fn -> Process.monitor(pid) end)
    state = schedule(%{state | watchers: watchers, idle: nil})
    view = snapshot(state)
    journal = KafkaIncidents.observe(Map.get(state, :kafka_journal), view, :join)
    {:reply, %{view | kafka_incidents: journal.events}, Map.put(state, :kafka_journal, journal)}
  end

  def handle_call({:open_study, service}, from, state),
    do: handle_call({:open_studies, [service]}, from, state)

  def handle_call({:open_studies, services}, _from, state) do
    view = snapshot(state)
    studies = Enum.reduce(services, view.studies, &Studies.open(&2, &1, view))
    {:reply, %{view | studies: studies}, save(Map.put(state, :studies, studies))}
  end

  def handle_call({:study, service, command}, _from, state) do
    studies = Studies.command(Map.get(state, :studies, %{}), service, command)
    state = state |> Map.put(:studies, studies) |> save()
    publish(snapshot(state), state.watchers, :traffic_settings)
    {:reply, :ok, state}
  end

  def handle_call({:control, {:meter, action, service}}, _from, state)
      when service in [:kafka, :rabbitmq, :sqs, :mongo, :redis] and action in [:start, :cancel] do
    view = snapshot(state)
    studies = Studies.open(view.studies, service, view)
    view = %{view | studies: studies}

    meters =
      case action do
        :start -> StudyMeter.start(view.meters, service, view)
        :cancel -> StudyMeter.cancel(view.meters, service)
      end

    state = state |> Map.merge(%{studies: studies, meters: meters}) |> save()
    view = %{view | meters: meters}
    publish(view, state.watchers, :traffic_settings)
    {:reply, view, state}
  end

  def handle_call({:control, :bandwidth_example}, from, state),
    do: handle_call({:control, {:recipe, :bandwidth}}, from, state)

  def handle_call({:control, {:recipe, id}}, _from, state) do
    recipe = Recipes.fetch!(id)

    state =
      cancel(state)
      |> Map.merge(%{
        model: Recipes.model(recipe),
        running: true,
        run_id: serial(),
        recipe_id: recipe.id,
        kafka_journal: nil,
        meters: %{}
      })

    view = snapshot(state)
    studies = Studies.open(%{}, recipe.service, view)
    studies = Enum.reduce(recipe.commands, studies, &Studies.command(&2, recipe.service, &1))
    journal = KafkaIncidents.observe(nil, view, :recipe)

    state =
      state |> Map.merge(%{studies: studies, kafka_journal: journal}) |> save() |> schedule()

    view = %{view | studies: studies}
    publish(view, state.watchers, :traffic_settings)
    {:reply, view, state}
  end

  def handle_call({:control, command}, _from, state) do
    state = state |> apply_control(command) |> clear_recipe(command) |> schedule()
    {state, view} = measure_studies(state, command)
    publish(view, state.watchers, :traffic_settings)
    {:reply, view, state}
  end

  @impl true
  def handle_info({:window, token}, %{timer: {_timer, token}} = state) do
    state = %{state | model: Model.step(state.model), timer: nil}
    {state, view} = measure_studies(state, :window)
    publish(view, state.watchers, :traffic_window)
    {:noreply, schedule(state)}
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    state = %{state | watchers: Map.delete(state.watchers, pid)}

    if map_size(state.watchers) == 0 do
      token = make_ref()
      idle = Process.send_after(self(), {:expire, token}, @idle_ms)
      {:noreply, %{cancel(state) | idle: {idle, token}}}
    else
      {:noreply, state}
    end
  end

  def handle_info({:expire, token}, %{idle: {_timer, token}} = state) do
    if Map.get(state, :room_key), do: RoomCheckpoints.forget(state.room_key)
    {:stop, :normal, state}
  end

  def handle_info(_obsolete, state), do: {:noreply, state}

  defp clear_recipe(state, command) when command in [:reset, :preset],
    do: Map.delete(state, :recipe_id)

  defp clear_recipe(state, _command), do: state

  defp apply_control(state, :play), do: %{cancel(state) | running: !state.running}

  defp apply_control(state, :reset),
    do: %{cancel(state) | model: Model.reset(state.model), run_id: serial()}

  defp apply_control(state, :preset),
    do: %{cancel(state) | model: Model.new(), running: true, run_id: serial()}

  defp apply_control(state, :link),
    do: apply_control(state, {:online, !state.model.config.online})

  defp apply_control(state, setting), do: %{state | model: Model.configure(state.model, setting)}

  defp schedule(%{running: true, watchers: watchers, timer: nil} = state)
       when map_size(watchers) > 0 do
    token = make_ref()
    %{state | timer: {Process.send_after(self(), {:window, token}, @period), token}}
  end

  defp schedule(state), do: state

  defp cancel(%{timer: nil} = state), do: state

  defp cancel(%{timer: {timer, _token}} = state) do
    Process.cancel_timer(timer)
    %{state | timer: nil}
  end

  defp measure_studies(state, cause) do
    reset? = cause in [:reset, :preset]
    view = snapshot(state)
    journal = KafkaIncidents.observe(unless(reset?, do: state[:kafka_journal]), view, cause)

    studies =
      if reset?, do: Studies.reset(view.studies, view), else: Studies.advance(view.studies, view)

    before = view.studies
    view = %{view | studies: studies}
    meters = if reset?, do: %{}, else: StudyMeter.observe(view.meters, view, before)
    state = save(Map.merge(state, %{studies: studies, meters: meters, kafka_journal: journal}))
    {state, %{view | meters: meters, kafka_incidents: journal.events}}
  end

  defp save(state) do
    # Salas abertas antes desta versão adquirem a chave no primeiro checkpoint.
    state =
      Map.put_new_lazy(state, :room_key, fn ->
        :ok = RoomCheckpoints.ensure_started()
        List.first(Registry.keys(BackendAtlas.CapacityRegistry, self()))
      end)

    :ok = RoomCheckpoints.remember(state.room_key, state)
    state
  end

  defp publish(view, watchers, kind), do: Enum.each(Map.keys(watchers), &send(&1, {kind, view}))

  defp snapshot(state) do
    state.model
    |> Model.view()
    |> Map.merge(Map.take(state, [:run_id, :running, :recipe_id]))
    |> Map.put(:studies, Map.get(state, :studies, %{}))
    |> Map.put(:meters, Map.get(state, :meters, %{}))
    |> Map.put(:kafka_incidents, get_in(state, [:kafka_journal, :events]) || [])
  end

  defp serial, do: System.unique_integer([:positive, :monotonic])
end
