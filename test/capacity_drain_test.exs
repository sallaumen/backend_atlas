defmodule BackendAtlas.Capacity.DrainTest do
  use ExUnit.Case, async: true
  alias BackendAtlas.Capacity.{Drain, Model}

  test "a previsão coincide com o esvaziamento de cada serviço com origem em zero" do
    for routing <- [:hot, :balanced], partitions <- 1..4, workers <- 1..3 do
      model =
        Model.new()
        |> Model.configure({:routing, routing})
        |> Model.configure({:partitions, partitions})
        |> Model.configure({:workers, workers})
        |> Model.step()
        |> Model.step()
        |> Model.configure({:producer_rate, 0})

      view = Model.view(model)
      future = Stream.iterate(model, &Model.step/1) |> Enum.take(12) |> Enum.map(&Model.view/1)

      for row <- view.rows do
        completion =
          Enum.find_index(future, fn frame ->
            Enum.find(frame.rows, &(&1.id == row.id)).backlog == 0
          end)

        assert Drain.estimate(view, row) == {:seconds, completion}
      end
    end
  end

  test "cortar Redis descarta imediatamente o saldo até a próxima medição" do
    model = Model.new() |> Model.step() |> Model.configure({:online, false})
    offline = Model.view(model)
    assert Drain.estimate(offline, row(offline, :kafka)) == :blocked
    assert Drain.estimate(offline, row(offline, :redis)) == :discarded
    online = model |> Model.configure({:online, true}) |> Model.view()
    assert Drain.estimate(online, row(online, :redis)) == :discarded

    stopped =
      model
      |> Model.configure({:online, true})
      |> Model.configure({:consumer_rate, 0})
      |> Model.view()

    assert Drain.estimate(stopped, row(stopped, :rabbitmq)) == :blocked
  end

  defp row(view, service), do: Enum.find(view.rows, &(&1.id == service))
end
