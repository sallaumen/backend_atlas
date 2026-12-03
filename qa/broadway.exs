# Execute num Atlas local sem outra instância Broadway ativa. Usa apenas IDs novos de estudo.
ExUnit.start(autorun: false)

defmodule BackendAtlas.Ingestion.RealBrokerTest do
  use ExUnit.Case, async: false
  alias BackendAtlas.Brokers.Rabbit
  alias BackendAtlas.Ingestion.{Kafka, RabbitMQ, Sample, Store}
  alias BackendAtlas.Ingestion.Supervisor, as: IngestionSupervisor

  @workers [RabbitMQ.Consumer, Kafka.Consumer]
  @hosts [{~c"127.0.0.1", 9092}]
  @retry [:backend_atlas, :ingestion, :retry]
  @tag timeout: 120_000
  test "replay, reject, stall storage, recover, restart and redrive with real brokers" do
    assert Enum.sort(Application.fetch_env!(:backend_atlas, :ingestion_workers)) ==
             Enum.sort(@workers)

    run = "qa-" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
    order = "pedido-" <> run
    partition = :erlang.phash2(order, 3)
    samples = Sample.events(run)
    initial_dlq = ready("atlas.reservas.erros")

    publish(samples)
    eventually("oito reservas por fonte", fn -> effects(order) == [[8, 8], [8, 8]] end)
    eventually("primeiro erro nas duas origens", fn -> errors(run, "invalid_units") == [1, 1] end)
    eventually("rejeição na DLQ", fn -> ready("atlas.reservas.erros") == initial_dlq + 1 end)
    publish(samples)

    eventually("duplicata inválida, nova posição no Kafka", fn ->
      errors(run, "invalid_units") == [2, 1]
    end)

    eventually("segunda rejeição física", fn ->
      ready("atlas.reservas.erros") == initial_dlq + 2
    end)

    publish([Sample.envelope(run <> "-1", order, 50)])

    eventually("colisão isolada em cada fonte", fn ->
      errors(run, "event_id_conflict") == [1, 1]
    end)

    assert effects(order) == [[8, 8], [8, 8]]
    before_lock = log_end(partition)
    eventually("offset confirmado após quarentena", fn -> committed(partition) == before_lock end)

    :ok = :telemetry.attach(run, @retry, &__MODULE__.observe_retry/4, self())
    on_exit(fn -> :telemetry.detach(run) end)
    owner = self()

    lock =
      Task.async(fn ->
        Postgrex.transaction(
          Store,
          fn conn ->
            # SHARE bloqueia os INSERTs, mas mantém SELECTs operacionais durante o experimento.
            Postgrex.query!(conn, "LOCK TABLE atlas_reservations IN SHARE MODE", [])
            send(owner, {:locked, self()})

            receive do
              :release -> :ok
            after
              45_000 -> raise "prazo do lock de QA"
            end
          end,
          timeout: 50_000
        )
      end)

    assert_receive {:locked, lock_pid}, 5_000

    try do
      publish([Sample.envelope(run <> "-stall", order, 2)])
      assert_receive {:retry, :rabbit, :lock_not_available}, 12_000
      assert_receive {:retry, :kafka, :lock_not_available}, 12_000
      assert effects(order) == [[8, 8], [8, 8]]
      assert log_end(partition) == before_lock + 1
      assert committed(partition) == before_lock

      # Estatísticas de quorum são amostradas pelo broker. Aguarde a amostra visível.
      eventually(
        "uma entrega em Unacked durante o lock",
        fn ->
          {queues, 0} =
            System.cmd(
              "docker",
              ~w(compose exec -T rabbitmq rabbitmqctl list_queues -p atlas name messages_unacknowledged)
            )

          queues =~ ~r/^atlas\.reservas\.v1\s+1\s*$/m
        end,
        24
      )

      assert committed(partition) == before_lock
    after
      send(lock_pid, :release)
      assert {:ok, :ok} = Task.await(lock, 5_000)
    end

    eventually("retomada e confirmação", fn ->
      effects(order) == [[9, 10], [9, 10]] and committed(partition) == before_lock + 1
    end)

    for worker <- @workers,
        do: assert(:ok == Supervisor.terminate_child(IngestionSupervisor, worker))

    try do
      corrected = Sample.envelope(run <> "-invalido", order, 3)
      publish([hd(samples), corrected, corrected])
      assert effects(order) == [[9, 10], [9, 10]]
      assert ready(RabbitMQ.Publisher.queue()) == 3
    after
      for worker <- @workers,
          do: assert({:ok, _} = Supervisor.restart_child(IngestionSupervisor, worker))
    end

    eventually("retomada da fila e do grupo, correção e idempotência", fn ->
      effects(order) == [[10, 13], [10, 13]] and committed(partition) == log_end(partition)
    end)

    assert errors(run, "invalid_units") == [2, 1]

    IO.puts(
      "Ensaio #{run}: duas projeções com 10 reservas / 13 unidades. Offset #{committed(partition)}, fila #{ready(RabbitMQ.Publisher.queue())}."
    )
  end

  @tag timeout: 150_000
  test "queda da VM depois do COMMIT e antes do ACK reentrega sem repetir o efeito" do
    run = "crash-" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
    order = "pedido-" <> run
    partition = :erlang.phash2(order, 3)
    before_crash = committed(partition)

    for worker <- @workers,
        do: assert(:ok == Supervisor.terminate_child(IngestionSupervisor, worker))

    audit_id =
      try do
        # Só o subprocesso descartável consome. Ele sai no callback síncrono de Telemetry,
        # depois dos dois COMMITs SQL e antes que qualquer batcher devolva mensagens ao Broadway.
        {output, code} =
          System.cmd(Path.expand("bin/mix"), ["run", "qa/broadway_crash.exs"],
            env: [{"ATLAS_QA_CRASH_ORDER", run}],
            stderr_to_stdout: true
          )

        assert code == 86, output
        assert effects(order) == [[1, 1], [1, 1]]

        eventually("canal encerrado devolve a entrega", fn ->
          ready(RabbitMQ.Publisher.queue()) == 1
        end)

        assert committed(partition) == before_crash
        [[id]] = Postgrex.query!(Store, "SELECT max(id) FROM atlas_batches", []).rows
        id
      after
        for worker <- @workers,
            do: assert({:ok, _} = Supervisor.restart_child(IngestionSupervisor, worker))
      end

    eventually("as duas reentregas passaram pela chave de idempotência", fn ->
      Postgrex.query!(
        Store,
        "SELECT source FROM atlas_batches WHERE id > $1 AND duplicates=1 AND applied=0 ORDER BY source",
        [audit_id]
      ).rows ==
        [["kafka"], ["rabbit"]] and committed(partition) == log_end(partition)
    end)

    assert effects(order) == [[1, 1], [1, 1]]

    IO.puts(
      "Queda após o COMMIT, #{run}: dois brokers reentregaram e cada projeção conservou uma reserva."
    )
  end

  def observe_retry(_, _, %{source: source, reason: reason}, pid),
    do: send(pid, {:retry, source, reason})

  defp publish(events) do
    for publisher <- [RabbitMQ.Publisher, Kafka.Publisher] do
      assert {:ok, length(events)} == publisher.publish(events)
    end
  end

  defp effects(order) do
    Postgrex.query!(
      Store,
      "SELECT count(*), sum(units)::bigint FROM atlas_reservations WHERE order_ref=$1 GROUP BY source ORDER BY source",
      [order]
    ).rows
  end

  defp errors(run, reason) do
    rows =
      Postgrex.query!(
        Store,
        "SELECT count(*) FROM atlas_quarantine WHERE reason=$2 AND position(convert_to($1,'UTF8') in payload)>0 GROUP BY source ORDER BY source",
        [run, reason]
      ).rows

    List.flatten(rows)
  end

  defp ready(queue) do
    {:ok, info} = Rabbit.with_channel(&AMQP.Queue.declare(&1, queue, passive: true))
    info.message_count
  end

  defp log_end(p) do
    {:ok, n} = :brod.resolve_offset(@hosts, Kafka.Publisher.topic(), p, :latest)
    n
  end

  defp committed(p) do
    {:ok, topics} = :brod.fetch_committed_offsets(@hosts, [], Kafka.Consumer.group())

    Enum.find_value(topics, fn topic ->
      if topic.name == Kafka.Publisher.topic() do
        Enum.find_value(topic.partitions, fn part ->
          if part.partition_index == p, do: part.committed_offset
        end)
      end
    end)
  end

  defp eventually(label, fun, attempts \\ 400)
  defp eventually(label, _, 0), do: flunk("Prazo excedido: #{label}")

  defp eventually(label, fun, attempts) do
    unless fun.() do
      Process.sleep(150)
      eventually(label, fun, attempts - 1)
    end
  end
end

%{failures: failures} = ExUnit.run()
:ok = Application.stop(:backend_atlas)
System.halt(if failures == 0, do: 0, else: 1)
