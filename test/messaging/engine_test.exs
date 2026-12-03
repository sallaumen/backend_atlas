defmodule BackendAtlas.Messaging.EngineTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Messaging.Engine

  @profiles [:sqs, :rabbitmq, :kafka, :mongo, :redis]
  @publish {:publish, "pedido.pago"}

  test "uma publicação com o consumidor offline só chega depois se houver onde recuperá-la" do
    for profile <- @profiles do
      result = run(profile, [:disconnect, @publish, :connect, :receive, :effect, :ack])
      assert result.published == 1

      if profile == :redis do
        assert {result.deliveries, result.effects, result.missed} == {0, 0, 1}
      else
        assert {result.deliveries, result.effects, result.missed} == {1, 1, 0}
      end
    end
  end

  test "reentregar antes do primeiro efeito não duplica o efeito" do
    result = run(:rabbitmq, [@publish, :receive, :disconnect, :connect, :receive, :effect, :ack])
    assert {result.redeliveries, result.effects, result.duplicates} == {1, 1, 0}
  end

  test "uma queda após o efeito e antes do progresso permite nova execução do mesmo ID" do
    commands = [
      @publish,
      :receive,
      :effect,
      :disconnect,
      :connect,
      :tick,
      :tick,
      :receive,
      :effect,
      :ack
    ]

    for profile <- @profiles do
      result = run(profile, commands)

      if profile == :redis do
        assert {result.deliveries, result.effects, result.duplicates} == {1, 1, 0}
      else
        assert {result.deliveries, result.effects, result.duplicates} == {2, 2, 1}
      end

      assert result.missed == 0
    end
  end

  test "confirmar cedo só abandona o efeito se a cópia local também for perdida" do
    for profile <- @profiles -- [:redis] do
      before_crash = [@publish, :receive, :ack]
      assert run(profile, before_crash).missed == 0
      assert run(profile, before_crash ++ [:effect]).effects == 1
      result = run(profile, before_crash ++ [:disconnect, :connect, :receive])
      assert {result.deliveries, result.effects, result.missed} == {1, 0, 1}
    end
  end

  test "a mesma falha devolve a entrega Rabbit imediatamente e conserva o lease SQS até o vencimento" do
    commands = [@publish, :receive, :disconnect, :connect, :tick]
    assert %{inflight: 0, pending: 1} = run(:rabbitmq, commands)
    assert %{inflight: 1, pending: 0} = run(:sqs, commands)
    assert %{pending: 1, inflight: 0} = run(:sqs, commands ++ [:tick])
  end

  test "o vencimento do lease não mata o handler e torna a cópia SQS visível novamente" do
    work = [@publish, :receive, :tick, :tick]
    assert %{inflight: 0, pending: 1, local: 1, cursor: "Recibo vencido"} = run(:sqs, work)
    result = run(:sqs, work ++ [:effect, :ack, :receive, :effect, :ack])
    assert %{redeliveries: 1, duplicates: 1, retained: 0} = result
  end

  test "expiração do armazenamento conserva uma entrega já em memória" do
    for profile <- [:sqs, :kafka, :mongo] do
      result = run(profile, [@publish, :receive, :expire, :effect])
      assert {result.retained, result.effects, result.missed} == {0, 1, 0}
    end
  end

  test "offset inválido move a posição para earliest; o commit só muda na ação explícita" do
    before_read = [:disconnect, @publish, :expire, @publish, :connect]
    assert %{pending: 1, missed: 1, cursor: "Commit · 0"} = run(:kafka, before_read)
    result = run(:kafka, before_read ++ [:receive, :effect, :ack])
    assert %{effects: 1, missed: 1, cursor: "Commit · 2", retained: 1} = result
    assert Enum.count(result.events, &(&1.kind == :reset)) == 1
  end

  test "MongoDB bloqueia retomada fora da janela até abertura explícita de um novo stream" do
    before_recovery = [:disconnect, @publish, :expire, @publish, :connect, :receive]
    assert %{blocked: true, deliveries: 0, missed: 1} = run(:mongo, before_recovery)
    recovered = run(:mongo, before_recovery ++ [:reopen, @publish, :receive, :effect, :ack])
    assert %{blocked: false, deliveries: 1, effects: 1, missed: 2} = recovered
  end

  test "a rota Rabbit é independente da presença do consumidor" do
    result =
      run(:rabbitmq, [@publish, :unbind, @publish, :expire, :bind, :receive, :effect, :ack])

    assert {result.deliveries, result.missed, result.effects, result.retained} == {1, 1, 1, 0}
  end

  test "Redis faz push no momento da publicação e perde o buffer volátil em caso de queda" do
    pushed = run(:redis, [@publish, @publish])
    assert {pushed.pending, pushed.deliveries, pushed.retained} == {2, 2, 0}
    result = run(:redis, [@publish, @publish, :receive, :disconnect])
    assert {result.pending, result.deliveries, result.missed} == {0, 2, 2}
  end

  test "a mesma reentrega com registro atômico suprime só o efeito do ID já registrado" do
    steps = [
      :idempotent,
      @publish,
      :receive,
      :effect,
      :disconnect,
      :connect,
      :receive,
      :effect,
      :ack,
      @publish,
      :receive,
      :effect,
      :ack
    ]

    assert %{
             deliveries: 3,
             effects: 2,
             redeliveries: 1,
             duplicates: 0,
             suppressed: 1,
             idempotent: true
           } =
             run(:rabbitmq, steps)

    assert %{idempotent: false} = run(:rabbitmq, steps ++ [:non_idempotent])
  end

  test "falha anterior ao efeito mantém a conexão e aplica a política de retry de cada perfil" do
    failed = [@publish, :receive, :fail]

    for profile <- [:rabbitmq, :kafka, :mongo] do
      assert %{online: true, pending: 1, local: 0} = run(profile, failed)

      assert %{redeliveries: 1, effects: 1, missed: 0} =
               run(profile, failed ++ [:receive, :effect])
    end

    assert %{online: true, pending: 0, inflight: 1} = run(:sqs, failed)
    assert %{redeliveries: 1} = run(:sqs, failed ++ [:tick, :tick, :receive])

    assert %{online: true, deliveries: 1, missed: 1, redeliveries: 0} =
             run(:redis, failed ++ [:receive])

    assert %{blocked: true, online: true} = run(:mongo, [@publish, :receive, :expire, :fail])
  end

  test "o erro injetado não desfaz um efeito nem um checkpoint já realizados" do
    for stage <- [:ack, :effect] do
      result = run(:rabbitmq, [@publish, :receive, stage, :fail])
      assert result.local == 1
      assert List.last(result.events).kind == :idle
    end
  end

  test "o mesmo roteiro reproduz estado e eventos em ordem cronológica" do
    commands = [@publish, :tick, :receive, :effect, :disconnect, :tick, :connect, :receive]
    result = run(:sqs, commands)
    assert result == run(:sqs, commands)
    times = Enum.map(result.events, & &1.time)
    assert Enum.sort(times) == times
  end

  defp run(profile, commands) do
    Enum.reduce(commands, Engine.new(profile), &Engine.step(&2, &1)) |> Engine.view()
  end
end
