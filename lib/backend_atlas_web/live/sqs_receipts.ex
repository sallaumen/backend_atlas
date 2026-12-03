defmodule BackendAtlasWeb.SqsReceipts do
  @moduledoc "Compara prazo de invisibilidade e ocupação do handler no mesmo eixo de tempo."
  use Phoenix.Component

  attr :attempts, :list, required: true
  attr :now, :integer, required: true
  def timeline(%{attempts: []} = assigns), do: ~H""

  def timeline(assigns) do
    first = hd(assigns.attempts).start
    last = Enum.max_by(assigns.attempts, &max(&1.expires, &1.due))
    last = max(last.expires, last.due)
    span = max(1, last - first)

    assigns =
      assign(assigns,
        first: first,
        last: last,
        span: span,
        now_percent: percent(min(last, max(assigns.now, first)) - first, span)
      )

    ~H"""
    <figure id="sqs-receipts-chart" class="receipt-chart">
      <figcaption><strong>Prazo e trabalho por recibo</strong>
        <span><i class="rk-lease"></i>Visibilidade<i class="rk-work"></i>Handler</span></figcaption>
      <div class="receipt-scale" aria-hidden="true">
        <span>t+{@first} s</span><span>t+{@last} s</span>
      </div>
      <div :for={r <- @attempts} class="receipt-attempt" data-receipt={r.number}>
        <b>R{r.number}<small> L{r.worker}</small></b>
        <div class="receipt-lines">
          <span class="receipt-track" aria-hidden="true">
            <i class="rk-lease" style={bar(r.start, r.expires, @first, @span)}></i>
            <i class="rk-work" style={bar(r.start, r.finished_at || r.due, @first, @span)}></i>
            <i class="rk-now" style={"left: #{@now_percent}%"}></i>
          </span>
          <span class="receipt-label">Recebido t+{r.start} · vence t+{r.expires} · {outcome(r)}<small :if={
            r[:initial_expiry] && r.expires > r.initial_expiry
          }> · prazo original t+{r.initial_expiry}</small></span>
        </div>
      </div>
    </figure>
    """
  end

  defp outcome(%{outcome: :running} = r), do: "handler previsto para t+#{r.due}"

  defp outcome(%{outcome: result, finished_at: second}) do
    label = %{
      deleted: "excluído",
      stale: "efeito com recibo vencido",
      failed: "handler falhou",
      interrupted: "interrompido"
    }

    "#{Map.fetch!(label, result)} em t+#{second}"
  end

  defp bar(first, last, start, span),
    do: "left: #{percent(first - start, span)}%; width: #{percent(last - first, span)}%"

  defp percent(value, span), do: Float.round(100 * value / span, 2)
end
