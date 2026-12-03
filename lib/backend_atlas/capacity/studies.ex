defmodule BackendAtlas.Capacity.Studies do
  @moduledoc """
  Bancadas de protocolo por sala. Cada uma começa no instante em que é aberta
  e continua a receber as janelas da mesma fonte ao navegar entre páginas.
  """

  alias BackendAtlas.Capacity.{MongoLab, RabbitLab, RedisLab, SqsLab}

  @models %{mongo: MongoLab, rabbitmq: RabbitLab, redis: RedisLab, sqs: SqsLab}

  def open(studies, service, view) when is_map_key(@models, service) do
    Map.put_new_lazy(studies, service, fn -> @models[service].new(view) end)
  end

  def open(studies, _service, _view), do: studies

  def advance(studies, view) do
    Map.new(studies, fn {service, state} -> {service, @models[service].advance(state, view)} end)
  end

  def command(studies, service, command) when is_map_key(studies, service) do
    Map.update!(studies, service, &@models[service].command(&1, command))
  end

  def command(studies, _service, _command), do: studies

  def reset(studies, view) do
    Map.new(studies, fn {service, _state} -> {service, @models[service].new(view)} end)
  end
end
