defmodule BackendAtlas.Lab.SessionTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Lab.Session

  test "retention after successful processing reports what expired in each log" do
    complete =
      Session.new()
      |> Session.dispatch({:profile, :left, :kafka})
      |> Session.dispatch({:profile, :right, :mongo})
      |> Session.dispatch({:scenario, :happy})
      |> finish()

    assert %{left: %{retained: 1}, right: %{retained: 1}} = Session.view(complete)
    view = complete |> Session.dispatch({:manual, :expire}) |> Session.view()
    assert %{left: %{retained: 0, effects: 1}, right: %{retained: 0, effects: 1}} = view
    assert view.findings.left =~ "retenção da partição"
    assert view.findings.right =~ "janela do oplog"
  end

  test "um único histórico distingue perda, reentrega e efeito nos dois perfis" do
    offline = Session.new() |> finish()

    assert %{left: %{effects: 1, missed: 0}, right: %{effects: 0, missed: 1}} =
             Session.view(offline)

    rabbit = Session.dispatch(offline, {:profile, :right, :rabbitmq})
    assert Session.view(rabbit).right.effects == 1
    assert Session.view(rabbit).history == Session.view(offline).history
  end

  test "desfazer uma intervenção manual preserva o índice do roteiro" do
    running = Session.new() |> Session.dispatch(:next)
    altered = Session.dispatch(running, {:manual, {:publish, "evento extra"}})
    assert Session.view(altered).step == 1
    assert Session.dispatch(altered, :undo) == running
    assert Session.view(Session.dispatch(altered, :reset)).history == []
  end

  test "chave de idempotência impede que uma reentrega aplique o efeito novamente" do
    run =
      Session.new()
      |> Session.dispatch({:scenario, :before_ack})
      |> Session.dispatch({:manual, :idempotent})
      |> finish()
      |> Session.view()

    assert %{deliveries: 2, effects: 1, suppressed: 1} = run.left
    assert %{deliveries: 1, effects: 1, suppressed: 0} = run.right
  end

  test "confirmação antecipada pode pular trabalho ainda retido no log" do
    view =
      Session.new()
      |> Session.dispatch({:profile, :left, :kafka})
      |> Session.dispatch({:scenario, :early_ack})
      |> finish()
      |> Session.view()

    assert %{retained: 1, effects: 0, missed: 1} = view.left
  end

  test "uma intenção inválida não muda o histórico da experiência" do
    session = Session.new()
    assert Session.dispatch(session, {:profile, :right, "invalid"}) == session
    assert Session.dispatch(session, {:manual, :unknown}) == session

    assert %{history: [], notice: notice} =
             session |> Session.dispatch({:manual, {:publish, "  "}}) |> Session.view()

    assert is_binary(notice)
  end

  test "retomar a aba reproduz intervenções e descarta históricos incompatíveis" do
    session =
      Session.new()
      |> Session.dispatch(:next)
      |> Session.dispatch({:manual, {:publish, "pedido.manual"}})
      |> Session.dispatch({:manual, :idempotent})

    assert session |> Session.dump() |> Session.restore() == session

    assert Session.restore(%{Session.dump(session) | "actions" => ["ação.removida"]}) ==
             Session.new()
  end

  test "rever preserva intervenções futuras, posição, pares de eventos e snapshots antigos" do
    session =
      Session.new()
      |> Session.dispatch(:next)
      |> Session.dispatch({:manual, {:publish, "fora.do.ar"}})
      |> Session.dispatch(:next)

    preview = Session.dispatch(session, {:seek, 1})

    assert %{position: 1, total: 3, step: 1, next_label: "Publicar “fora.do.ar”"} =
             Session.view(preview)

    assert Session.restore(Session.dump(preview)) == preview
    assert Session.dump(preview) |> Map.delete("position") |> Session.restore() == session
    assert preview |> Session.dispatch(:next) |> Session.dispatch(:next) == session
    assert Session.dispatch(preview, :latest) == session
    assert Session.dispatch(preview, :undo) == preview

    %{frames: [_, frame, _]} = Session.view(session)
    assert %{source: :manual, position: 2} = frame
    assert Enum.map(frame.left, & &1.kind) == [:publish, :stored]
    assert Enum.map(frame.right, & &1.kind) == [:publish, :missed]
  end

  test "publicar durante a revisão cria uma continuação só quando a intervenção é válida" do
    finished = finish(Session.new())
    review = Session.dispatch(finished, {:seek, 1})
    invalid = Session.dispatch(review, {:manual, {:publish, ""}})
    assert invalid.future == review.future
    branched = Session.dispatch(invalid, {:manual, {:publish, "nova.hipótese"}})
    assert %{position: 2, total: 2, step: 1} = Session.view(branched)
    assert branched.future == []
    assert Session.view(finished).left.effects == 1
    assert Session.view(branched).left.effects == 0
  end

  test "o mesmo broker recebe os mesmos IDs com uma política de efeito diferente por lado" do
    session =
      Session.new()
      |> Session.dispatch({:scenario, :before_ack})
      |> Session.dispatch(:suggest_pair)
      |> Session.dispatch({:manual, {:lane_policy, :right, true}})
      |> finish()

    view = Session.view(session)
    assert view.left.profile == view.right.profile
    assert %{deliveries: 2, effects: 2, suppressed: 0} = view.left
    assert %{deliveries: 2, effects: 1, suppressed: 1} = view.right
    assert [%{left: [], right: [%{kind: :policy}]} | _] = view.frames
    assert Session.restore(Session.dump(session)) == session
  end

  defp finish(session) do
    Enum.reduce(Session.view(session).steps, session, fn _, acc ->
      Session.dispatch(acc, :next)
    end)
  end
end
