defmodule BackendAtlasWeb.Format do
  @moduledoc "Números das leituras e previsões com vírgula decimal."
  def decimal(value, precision \\ 2)
  def decimal(value, _precision) when is_integer(value), do: Integer.to_string(value)

  def decimal(value, precision) when is_float(value) do
    value
    |> :erlang.float_to_binary([:compact, decimals: precision])
    |> String.trim_trailing(".0")
    |> String.replace(".", ",")
  end
end
