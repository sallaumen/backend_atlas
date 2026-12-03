defmodule BackendAtlas.Messaging.DeadLetterTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Lab.Script
  alias BackendAtlas.Messaging.{DeadLetter, Engine, State}

  @publish {:publish, "pedido.incompativel"}

  test "republishing a dead letter puts it behind ready messages and before later publications" do
    run =
      run(:rabbitmq, Script.commands(:poison))
      |> apply_commands([{:publish, "ready"}, :redrive, {:publish, "later"}])

    Enum.reduce([2, 1, 3], run, fn id, state ->
      delivered = Engine.step(state, :receive)
      assert delivered.handler.id == id
      apply_commands(delivered, [:effect, :ack])
    end)
  end

  test "SQS conta recepções através da queda; RabbitMQ conta erros registrados pelo worker" do
    trace = [
      :enable_dlq,
      @publish,
      :receive,
      :disconnect,
      :connect,
      :tick,
      :tick,
      :receive,
      :fail
    ]

    sqs = run(:sqs, trace)
    rabbit = run(:rabbitmq, trace)

    assert %{deliveries: 2, failures: 1, dlq_order: nil} = State.fetch(sqs, 1)
    assert %{deliveries: 2, failures: 1, dlq_order: nil} = State.fetch(rabbit, 1)
    assert %{dlq_order: nil} = sqs |> Engine.step(:receive) |> State.fetch(1)

    assert %{dlq_order: 1, deliveries: 2} =
             sqs |> apply_commands([:tick, :tick, :receive]) |> State.fetch(1)

    assert %{dlq_order: 1, deliveries: 3} =
             rabbit |> apply_commands([:receive, :fail]) |> State.fetch(1)
  end

  test "a chave de negócio acompanha o reenvio; o novo envelope SQS tem novo prazo e contador" do
    isolated = run(:sqs, Script.commands(:poison))
    entry = State.fetch(isolated, 1)
    assert entry.dlq_order == 1
    assert %{dead_letters: 1, missed: 0, pending: 0, retained: 0} = Engine.view(isolated)
    assert DeadLetter.envelope_id(entry) == "sqs-M001.1"

    recovered = apply_commands(isolated, [:expire, :redrive, :receive, :effect, :ack])
    entry = State.fetch(recovered, 1)
    assert recovered.sequence == 1
    assert %{dlq_order: nil, born: 12, receives: 1, effects: 1, failures: 0} = entry
    assert DeadLetter.envelope_id(entry) == "sqs-M001.2"
    assert %{kind: :ack, message_id: 1} = hd(recovered.events)
    assert %{dead_letters: 0, missed: 0, effects: 1} = Engine.view(recovered)
  end

  test "na DLQ Standard o prazo usa a origem; na fila de falhas Rabbit sem TTL o ID permanece" do
    for profile <- [:sqs, :rabbitmq] do
      isolated = run(profile, Script.commands(:poison))
      assert %{dlq_order: 1} = isolated |> Engine.step(:expire) |> State.fetch(1)

      later = apply_commands(isolated, [:expire, :tick, :tick, :tick, :tick])
      assert later.clock == 16

      if profile == :sqs do
        assert %{dlq_order: nil, stored: false} = State.fetch(later, 1)
        assert %{kind: :expired, message_id: 1} = hd(later.events)
        assert %{kind: :idle} = later |> Engine.step(:redrive) |> Map.fetch!(:events) |> hd()
      else
        assert %{dlq_order: 1, stored: false} = State.fetch(later, 1)
      end
    end
  end

  test "redrive Rabbit mantém a cópia quando a publicação não pode voltar à fila vinculada" do
    isolated = run(:rabbitmq, Script.commands(:poison))
    held = apply_commands(isolated, [:disable_dlq, :unbind, :redrive])
    assert %{dlq_order: 1, stored: false} = State.fetch(held, 1)
    restored = apply_commands(held, [:bind, :redrive, :receive, :effect, :ack])

    assert %{id: 1, dlq_order: nil, deliveries: 3, effects: 1, failures: 0} =
             State.fetch(restored, 1)
  end

  test "nos perfis sem desvio, o erro repetido continua tendo a semântica original" do
    for profile <- [:kafka, :mongo, :redis] do
      state = run(profile, Script.commands(:poison))
      assert state.dlq_enabled == false
      assert State.fetch(state, 1).dlq_order == nil

      if profile == :redis do
        assert state.handler == nil
        assert State.fetch(state, 1).deliveries == 1
      else
        assert state.handler.id == 1
        assert State.fetch(state, 1).deliveries == 3
      end
    end
  end

  defp run(profile, commands), do: apply_commands(Engine.new(profile), commands)
  defp apply_commands(state, commands), do: Enum.reduce(commands, state, &Engine.step(&2, &1))
end
