defmodule BackendAtlas.Messaging.Engine do
  @moduledoc """
  Núcleo funcional do laboratório. Com o mesmo perfil e comandos, o valor
  final e a sequência de observações são idênticos. Não utiliza relógio real,
  processos, serviços de mensageria ou armazenamento externo.
  """
  alias BackendAtlas.Messaging.{DeadLetter, Retention, State, Transport, View, Worker}

  @type profile :: State.profile()
  @type command ::
          {:publish, String.t()}
          | :receive
          | :effect
          | :fail
          | :ack
          | :disconnect
          | :connect
          | :tick
          | :expire
          | :bind
          | :unbind
          | :reopen
          | :idempotent
          | :non_idempotent
          | :enable_dlq
          | :disable_dlq
          | :redrive

  @spec new(profile()) :: State.t()
  def new(profile) when profile in [:sqs, :rabbitmq, :kafka, :mongo, :redis],
    do: %State{profile: profile, inbox: :queue.new()}

  @spec step(State.t(), command()) :: State.t()
  def step(state, {:publish, payload}) when is_binary(payload),
    do: Transport.publish(state, payload)

  def step(state, command) when command in [:receive, :effect, :ack, :fail],
    do: Worker.handle(state, command)

  def step(state, command) when command in [:idempotent, :non_idempotent] do
    enabled = command == :idempotent
    title = if enabled, do: "Efeito idempotente", else: "Efeito sem deduplicação"

    detail =
      if enabled do
        "O destino verifica event_id e grava a chave junto com o efeito em uma única operação."
      else
        "O destino registra cada execução e aceita repetir o efeito para o mesmo event_id."
      end

    State.note(%{state | idempotent: enabled}, :policy, title, detail)
  end

  def step(state, :enable_dlq), do: DeadLetter.configure(state, true)
  def step(state, :disable_dlq), do: DeadLetter.configure(state, false)
  def step(state, :redrive), do: DeadLetter.redrive(state)

  def step(state, :disconnect), do: Worker.disconnect(state)
  def step(state, :connect), do: Worker.connect(state)
  def step(state, :tick), do: Retention.advance(state, 1)
  def step(state, :expire), do: Retention.advance(state, Retention.window())
  def step(state, :reopen), do: Transport.reopen(state)

  def step(%{profile: :rabbitmq} = state, :unbind) do
    %{state | bound: false}
    |> State.note(
      :unbind,
      "Binding removido",
      "A fila mantém as mensagens já roteadas. Novas publicações não encontrarão esta fila."
    )
  end

  def step(%{profile: :rabbitmq} = state, :bind) do
    %{state | bound: true}
    |> State.note(:bind, "Binding presente", "A routing key encaminha novas publicações à fila.")
  end

  def step(state, command) when command in [:bind, :unbind],
    do:
      State.note(
        state,
        :info,
        "Sem binding RabbitMQ",
        "A topologia deste perfil permaneceu como estava."
      )

  @spec view(State.t()) :: View.t()
  def view(state), do: View.of(state)
end
