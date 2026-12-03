defmodule BackendAtlas.Ingestion.Reservation do
  @moduledoc "Validates the reserva.criada v1 contract and returns stable rejection reasons for quarantine."
  @max_bytes 16_384
  @identifier ~r/\A[A-Za-z0-9][A-Za-z0-9_.:-]{0,95}\z/

  def decode(body) when is_binary(body) and byte_size(body) > @max_bytes,
    do: {:invalid, :payload_too_large}

  def decode(body) when body in [nil, :undefined], do: {:invalid, :missing_payload}

  def decode(body) when is_binary(body) do
    case Jason.decode(body) do
      {:ok,
       %{"v" => 1, "tipo" => "reserva.criada", "id" => id, "pedido" => order, "unidades" => units}} ->
        cond do
          not identifier?(id) -> {:invalid, :invalid_event_id}
          not identifier?(order) -> {:invalid, :invalid_order}
          not is_integer(units) or units not in 1..100 -> {:invalid, :invalid_units}
          true -> {:valid, %{id: id, order: order, units: units}}
        end

      {:ok, _} ->
        {:invalid, :unsupported_envelope}

      {:error, _} ->
        {:invalid, :invalid_json}
    end
  end

  def preview(body), do: binary_part(body, 0, min(byte_size(body), @max_bytes))
  def digest(body), do: Base.encode16(:crypto.hash(:sha256, body), case: :lower)

  defp identifier?(value) when is_binary(value) and byte_size(value) in 1..96,
    do: Regex.match?(@identifier, value)

  defp identifier?(_), do: false
end
