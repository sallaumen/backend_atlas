# Executar com bin/mix run --no-start qa/carga_virtual.exs.
# Acelera apenas o relógio do domínio, sem navegador e sem serviços externos.
defmodule AtlasVirtualLoad do
  alias BackendAtlas.Capacity.{KafkaIncidents, Model, Studies}
  alias BackendAtlas.Capacity.RabbitLab

  def run do
    model =
      [
        producer_rate: 100,
        consumer_rate: 12,
        workers: 4,
        partitions: 6,
        replication_factor: 3,
        min_isr: 2,
        fetch_kib: 8
      ]
      |> Enum.reduce(Model.new(), &Model.configure(&2, &1))

    initial = view(model)
    studies = Enum.reduce([:rabbitmq, :sqs, :mongo, :redis], %{}, &Studies.open(&2, &1, initial))
    journal = KafkaIncidents.observe(nil, initial, :join)

    {elapsed, {model, studies, _, max_bytes}} =
      :timer.tc(fn ->
        Enum.reduce(1..7200, {model, studies, journal, 0}, &window/2)
      end)

    IO.puts("Segundos virtuais: #{model.second}. IDs oferecidos: #{model.published}.")
    IO.puts("Maior estado serializado observado a cada 60 janelas: #{max_bytes} bytes.")

    IO.puts(
      "Amostras de DLX: #{RabbitLab.dlx(studies.rabbitmq).observed}. Tempo de execução: #{elapsed / 1_000_000} s."
    )
  end

  defp window(second, {model, studies, journal, max_bytes}) do
    command = intervention(rem(second, 240))
    model = if command, do: Model.configure(model, command), else: model
    journal = if command, do: KafkaIncidents.observe(journal, view(model), command), else: journal
    model = Model.step(model)
    view = view(model)
    studies = Studies.advance(studies, view)
    journal = KafkaIncidents.observe(journal, view, :window)

    %{total_consumed: read, total_rejected: refused, backlog: lag} =
      Enum.find(view.rows, &(&1.id == :kafka))

    true = read + refused + lag == view.published
    true = Enum.all?(view.rows, &(length(&1.history) <= 24 and &1.backlog >= 0))
    true = length(journal.events) <= 12 and length(model.publication_clock) <= 64
    dlx = RabbitLab.dlx(studies.rabbitmq)
    true = dlx.observed == dlx.confirmed + dlx.pending
    bytes = if rem(second, 60) == 0, do: :erlang.external_size({model, studies, journal}), else: 0
    {model, studies, journal, max(bytes, max_bytes)}
  end

  defp view(model), do: Map.put(Model.view(model), :run_id, 1)
  defp intervention(30), do: {:broker_online, 1, false}
  defp intervention(60), do: {:broker_online, 2, false}
  defp intervention(90), do: {:online, false}
  defp intervention(120), do: {:broker_online, 2, true}
  defp intervention(150), do: {:online, true}
  defp intervention(180), do: {:broker_online, 1, true}
  defp intervention(_), do: nil
end

AtlasVirtualLoad.run()
