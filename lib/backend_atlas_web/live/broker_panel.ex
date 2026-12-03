defmodule BackendAtlasWeb.BrokerPanel do
  @moduledoc false
  use Phoenix.Component

  attr :result, :any, required: true
  attr :start_command, :string, required: true

  def status(assigns) do
    ~H"""
    <div class="br-reading" aria-live="polite">
      <%= case @result do %>
        <% {:ok, ready} when is_integer(ready) -> %>
          <div><strong>{ready}</strong><span>Ready · na fila</span></div>
        <% {:ok, %{next: next, log_end: log_end}} -> %>
          <div><strong>{log_end}</strong><span>Fim do log · P0</span></div>
          <div>
            <strong>{next || "—"}</strong><span>{if is_nil(next),
              do: "Grupo sem commit",
              else: "Próximo do grupo"}</span>
          </div>
        <% :pending -> %>
          <p>Consultando o broker…</p>
        <% {:error, reason} -> %>
          <p class="br-error">
            {error_text(reason)} <code>{@start_command}</code> · Atualize a leitura.
          </p>
      <% end %>
    </div>
    """
  end

  attr :entries, :list, required: true
  attr :id, :string, required: true

  def receipts(assigns) do
    ~H"""
    <section class="br-receipts" id={@id} aria-live="polite" aria-label="Recibos desta aba">
      <h3>Recibos desta aba</h3>
      <p :if={@entries == []}>Aguardando a primeira operação.</p>
      <ol :if={@entries != []}>
        <li :for={{action, result} <- @entries}>
          <%= case result do %>
            <% {:ok, receipt} -> %>
              <b>{verb(action, receipt)}</b>
              <span>{receipt[:order]} <code>{receipt.id}</code></span>
              <small :if={Map.has_key?(receipt, :offset)}>Partição {receipt.partition} · offset {receipt.offset}</small>
              <small :if={Map.has_key?(receipt, :tag)}>Delivery tag {receipt.tag} · redelivered={to_string(
                receipt.redelivered
              )}</small>
            <% {:error, reason} -> %>
              <b class="br-error">{error_text(reason)}</b>
          <% end %>
        </li>
      </ol>
    </section>
    """
  end

  defp verb(:publish, %{offset: _}), do: "Gravado no log"
  defp verb(:publish, _), do: "Confirmado pelo broker"
  defp verb(:finish, %{offset: _}), do: "Processado · commit verificado"
  defp verb(:finish, _), do: "Processado · ACK enviado"
  defp verb(:interrupt, %{offset: _}), do: "Lido · saída sem commit"
  defp verb(:interrupt, _), do: "Canal fechado sem ACK"
  defp verb(:replay, _), do: "Relido pelo offset"

  defp error_text(:no_delivery), do: "Nenhuma entrega chegou durante a espera."

  defp error_text(:invalid_payload),
    do: "O handler recusou o formato. A entrega ficou sem confirmação."

  defp error_text(:unroutable), do: "O exchange devolveu a publicação por falta de rota."
  defp error_text(:publisher_nack), do: "O RabbitMQ recusou a publicação."

  defp error_text(reason) when reason in [:confirm_unknown, :timeout, :commit_unknown],
    do: "O prazo terminou sem confirmação. Consulte o broker antes de repetir."

  defp error_text(:offset_missing), do: "O registro já saiu da retenção ou o offset não existe."

  defp error_text(:consumer_busy),
    do: "Outra aba está consumindo pelo grupo. Tente novamente após o recibo."

  defp error_text(_), do: "Operação sem resposta válida do broker."
end
