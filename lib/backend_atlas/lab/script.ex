defmodule BackendAtlas.Lab.Script do
  @moduledoc """
  Vocabulário comum aos dois lados da bancada. Um roteiro é só uma lista de
  comandos de domínio. O texto exibido é derivado do comando que será enviado.
  """
  alias BackendAtlas.Lab.Catalog
  alias BackendAtlas.Messaging.Engine

  @publish {:publish, "pedido.criado"}
  @happy [@publish, :receive, :effect, :ack]
  @offline [:disconnect, @publish, :connect, :receive, :effect, :ack]
  @before_ack [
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
  @retention [:disconnect, @publish, :expire, :connect, :receive, :effect, :ack]
  @handler_failure [@publish, :receive, :fail, :tick, :tick, :receive, :effect, :ack]
  @poison [
    :enable_dlq,
    {:publish, "pedido.incompativel"},
    :receive,
    :fail,
    :tick,
    :tick,
    :receive,
    :fail,
    :tick,
    :tick,
    :receive
  ]
  @early_ack [@publish, :receive, :ack, :disconnect, :connect, :receive, :effect]

  @spec commands(Catalog.scenario_id()) :: [Engine.command()]
  def commands(:happy), do: @happy
  def commands(:offline), do: @offline
  def commands(:before_ack), do: @before_ack
  def commands(:retention), do: @retention
  def commands(:handler_failure), do: @handler_failure
  def commands(:poison), do: @poison
  def commands(:early_ack), do: @early_ack

  @labels %{
    receive: "Receber mensagem",
    effect: "Aplicar efeito",
    fail: "Falhar processamento",
    ack: "Confirmar progresso",
    disconnect: "Desconectar consumidor",
    connect: "Reconectar consumidor",
    tick: "Avançar 1 unidade",
    expire: "Avançar até a expiração",
    enable_dlq: "Ativar fila de falhas",
    disable_dlq: "Desativar desvio para DLQ",
    redrive: "Reenviar lote da DLQ",
    reopen: "Abrir novo change stream",
    unbind: "Remover binding",
    bind: "Restaurar binding",
    idempotent: "Ativar efeito idempotente",
    non_idempotent: "Desativar efeito idempotente"
  }

  def manual?(command), do: Map.has_key?(@labels, command)
  def parse(name), do: Enum.find(Map.keys(@labels), &(Atom.to_string(&1) == name))

  def label({:lane_policy, side, enabled}) do
    verb = if enabled, do: "Ativar", else: "Desativar"
    lane = if side == :left, do: "A", else: "B"
    "#{verb} idempotência no serviço #{lane}"
  end

  def label({:publish, payload}), do: "Publicar “#{payload}”"
  def label(command), do: Map.fetch!(@labels, command)
end
