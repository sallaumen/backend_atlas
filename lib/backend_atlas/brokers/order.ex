defmodule BackendAtlas.Brokers.Order do
  @moduledoc "Order envelope for the manual lab. Its handler returns a receipt for the delivery."

  def new(order) when is_binary(order) do
    case String.trim(order) do
      value when byte_size(value) in 1..120 ->
        {:ok,
         %{
           "id" => Base.encode16(:crypto.strong_rand_bytes(8), case: :lower),
           "tipo" => "pedido.criado",
           "pedido" => value
         }}

      _ ->
        {:error, :invalid_order}
    end
  end

  def receipt(body) when body in [nil, :undefined], do: {:error, :invalid_payload}

  def receipt(body) do
    case Jason.decode(body) do
      {:ok, %{"tipo" => "pedido.criado", "id" => id, "pedido" => order}}
      when is_binary(id) and is_binary(order) ->
        {:ok, %{id: id, order: order}}

      _ ->
        {:error, :invalid_payload}
    end
  end
end
