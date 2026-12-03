# Execute com apenas a integração escolhida habilitada e a respectiva infraestrutura pronta.
ExUnit.start(autorun: false)

defmodule BackendAtlas.Ingestion.SingleStudyTest do
  use ExUnit.Case, async: false
  alias BackendAtlas.Ingestion.{Sample, Store}

  test "um único consumidor recebe e persiste as entregas do seu publicador" do
    study =
      case System.fetch_env!("ATLAS_BROADWAY") do
        "rabbitmq" -> BackendAtlasWeb.Studies.RabbitMQ.details()
        "kafka" -> BackendAtlasWeb.Studies.Kafka.details()
      end

    assert [study.consumer] == Broadway.all_running()
    run = "solo-" <> Base.encode16(:crypto.strong_rand_bytes(6), case: :lower)
    order = "pedido-" <> run
    assert {:ok, 10} = study.publisher.publish(Sample.events(run))
    await_effects(order, study.source, 8, 300)
    assert {:ok, 10} = study.publisher.publish(Sample.events(run))
    repaired = Sample.envelope(run <> "-invalido", order, 1)
    assert {:ok, 1} = study.publisher.publish([repaired])
    await_effects(order, study.source, 9, 180)
    IO.puts("#{study.title} · #{run} · 1 pipeline ativo · 9 reservas da origem selecionada")
  end

  defp await_effects(_, _, _, 0), do: flunk("prazo de consumo excedido")

  defp await_effects(order, source, count, attempts) do
    rows =
      Postgrex.query!(
        Store,
        "SELECT source,count(*) FROM atlas_reservations WHERE order_ref=$1 GROUP BY source",
        [order]
      ).rows

    unless rows == [[to_string(source), count]] do
      Process.sleep(150)
      await_effects(order, source, count, attempts - 1)
    end
  end
end

%{failures: failures} = ExUnit.run()
:ok = Application.stop(:backend_atlas)
System.halt(if failures == 0, do: 0, else: 1)
