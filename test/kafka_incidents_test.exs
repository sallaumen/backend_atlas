defmodule BackendAtlas.Capacity.KafkaIncidentsTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{KafkaIncidents, Model, Recipes}

  test "queda, recuperação e alterações no mesmo instante preservam a ordem" do
    model = Recipes.fetch!(:isr) |> Recipes.model()
    journal = KafkaIncidents.observe(nil, Model.view(model), :join)
    cut = {:broker_online, 1, false}
    down = Model.configure(model, cut)
    journal = KafkaIncidents.observe(journal, Model.view(down), cut)
    [failure] = journal.events
    assert failure.second == 0
    assert [%{before: %{leader: 1}, after: %{leader: 2, writable: false}} | _] = failure.changes
    assert Enum.all?(failure.changes, &(&1.before.writable and not &1.after.writable))
    reconnect = {:broker_online, 1, true}
    up = Model.configure(down, reconnect)
    journal = KafkaIncidents.observe(journal, Model.view(up), reconnect)
    assert [%{sequence: 2, second: 0}, ^failure] = journal.events

    assert KafkaIncidents.observe(journal, Model.view(Model.step(up)), :window).events ==
             journal.events
  end

  test "mudar o número de partições registra uma fotografia de outro tópico" do
    model = Model.new()
    journal = KafkaIncidents.observe(nil, Model.view(model), :join)
    change = {:partitions, 6}
    next = Model.configure(model, change)
    journal = KafkaIncidents.observe(journal, Model.view(next), change)
    [event] = journal.events
    assert length(event.changes) == 6
    assert Enum.all?(event.changes, &(is_nil(&1.before) and is_map(&1.after)))
  end

  test "alterações têm custo limitado mesmo com oscilações frequentes" do
    model = Model.new()
    initial = KafkaIncidents.observe(nil, Model.view(model), :join)

    {_, journal} =
      Enum.reduce(1..40, {model, initial}, fn n, {m, journal} ->
        command = {:broker_online, 1, rem(n, 2) == 0}
        changed = Model.configure(m, command)
        {changed, KafkaIncidents.observe(journal, Model.view(changed), command)}
      end)

    assert Enum.map(journal.events, & &1.sequence) == Enum.to_list(40..29//-1)
  end
end
