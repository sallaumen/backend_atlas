defmodule BackendAtlas.Lab.TraceQuery do
  @moduledoc """
  Filtra observações dos dois destinos pelo ID de negócio e pela família
  de evento. Preserva a posição do comando e o índice original de cada fato.
  """
  @families [
    {"origem", "Publicação e armazenamento", [:publish, :stored, :visible]},
    {"entrega", "Entregas e leitura", [:delivery, :redelivery, :handler]},
    {"efeito", "Efeitos e deduplicação", [:effect, :duplicate, :suppressed]},
    {"confirmacao", "Confirmações", [:ack]},
    {"perda", "Perdas e expiração", [:missed, :buffer_lost, :expired]},
    {"falha", "Falhas de processamento", [:failed]},
    {"dlq", "DLQ e reenvio", [:dead_letter, :redrive]},
    {"conexao", "Conexão e retomada",
     [:connect, :disconnect, :offline, :resume, :reopen, :reset]},
    {"config", "Relógio e configuração", [:clock, :policy, :bind, :unbind]},
    {"avisos", "Espera e avisos", [:idle, :info, :warning]}
  ]

  def choices, do: Enum.map(@families, fn {key, label, _} -> {key, label} end)

  def ids(frames) do
    frames
    |> Enum.flat_map(&(&1.left ++ &1.right))
    |> Enum.map(& &1.message_id)
    |> Enum.reject(&is_nil/1)
    |> Enum.uniq()
    |> Enum.sort()
  end

  def run(frames, id, family) do
    types = Enum.find_value(@families, fn {key, _, kinds} -> key == family && kinds end)

    Enum.flat_map(frames, fn frame ->
      left = matches(frame.left, id, types)
      right = matches(frame.right, id, types)

      if left != [] or right != [] or (is_nil(id) and is_nil(types)),
        do: [%{frame | left: left, right: right}],
        else: []
    end)
  end

  defp matches(events, id, types) do
    for {event, index} <- Enum.with_index(events),
        is_nil(id) or event.message_id == id,
        is_nil(types) or event.kind in types,
        do: {event, index}
  end
end
