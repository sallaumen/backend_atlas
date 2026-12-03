defmodule BackendAtlasWeb.MongoLabLive do
  @moduledoc "Bancada de cursores MongoDB Change Streams ligada ao relógio da sala."
  use Phoenix.LiveComponent
  alias BackendAtlas.Capacity.{MongoLab, Room}
  alias BackendAtlas.Capacity.MongoLab.Collection
  alias BackendAtlasWeb.MongoCollection

  @intents %{
    "pause" => :pause,
    "resume" => :resume,
    "fresh" => :fresh,
    "fail" => :fail,
    "start_after" => :start_after
  }

  @impl true
  def update(assigns, socket) do
    room = assigns.room
    lab = Map.get_lazy(room[:studies] || %{}, :mongo, fn -> MongoLab.new(room) end)
    cursors = for {id, cursor} <- Enum.sort(lab.cursors), do: {id, Collection.cursor(cursor)}

    {:ok,
     socket
     |> assign(assigns)
     |> assign(lab: lab, collection: Collection.current(lab), cursors: cursors)}
  end

  @impl true
  def handle_event("recreate", _, socket), do: issue(socket, :recreate)

  def handle_event("window", %{"limit" => limit}, socket) do
    case Enum.find(MongoLab.limits(), &(to_string(&1) == limit)) do
      nil -> {:noreply, socket}
      limit -> issue(socket, {:window, limit})
    end
  end

  def handle_event("deduplicate", %{"cursor" => raw, "enabled" => enabled}, socket)
      when raw in ["1", "2", "3", "4"] and enabled in ["true", "false"],
      do: issue(socket, {:deduplicate, String.to_integer(raw), enabled == "true"})

  def handle_event("cursor", %{"cursor" => raw, "action" => action}, socket)
      when raw in ["1", "2", "3", "4"] do
    with {id, ""} <- Integer.parse(raw),
         true <- Map.has_key?(socket.assigns.lab.cursors, id),
         {:ok, command} <- Map.fetch(@intents, action) do
      issue(socket, {command, id})
    else
      _ -> {:noreply, socket}
    end
  end

  def handle_event(_, _, socket), do: {:noreply, socket}

  defp issue(%{assigns: %{room_pid: pid}} = socket, command) when is_pid(pid) do
    Room.study(pid, :mongo, command)
    {:noreply, socket}
  end

  defp issue(socket, _), do: {:noreply, socket}

  @impl true
  def render(assigns) do
    ~H"""
    <section id={@id} class="mongo-lab" aria-labelledby="mongo-lab-heading">
      <header class="mongo-lab-head">
        <div>
          <span class="mongo-service-name">MongoDB · Change Streams</span>
          <h2 id="mongo-lab-heading">Cursores e retomada</h2>
          <p>Cada observador acompanha as escritas e guarda o próprio token.</p>
        </div>
        <div class="mongo-window" role="group" aria-label="Mudanças retidas no oplog">
          <span>Janela do oplog</span>
          <div>
            <button
              :for={limit <- MongoLab.limits()}
              type="button"
              id={"mongo-limit-#{limit}"}
              phx-click="window"
              phx-value-limit={limit}
              phx-target={@myself}
              aria-label={"Reter #{limit} mudanças"}
              aria-pressed={to_string(@lab.limit == limit)}
            >{limit}</button>
          </div>
        </div>
      </header>
      <MongoCollection.panel state={@collection} target={@myself} />
      <div id="mongo-oplog" class="mongo-oplog">
        <div class="mongo-oplog-name">
          <b>Histórico disponível</b>
          <strong>{if @lab.head > 0,
            do: "#{change(@lab.oldest)} – #{change(@lab.head)}",
            else: "Sem mudanças"}</strong>
          <MongoCollection.marker :if={@collection.latest} state={@collection} />
        </div>
        <div class="mongo-retention">
          <div aria-hidden="true" class="mongo-fill">
            <i style={"width:#{retained(@lab) * 100 / @lab.limit}%"}></i>
          </div>
          <span>{retained(@lab)} de {@lab.limit} mudanças · {@lab.oldest - 1} fora da janela</span>
        </div>
      </div>
      <div id="mongo-observers" class="mongo-observers">
        <section
          :for={{id, cursor} <- @cursors}
          id={"mongo-cursor-#{id}"}
          class="mongo-observer"
          data-status={cursor.status}
          aria-labelledby={"mongo-cursor-name-#{id}"}
        >
          <div class="mongo-observer-name">
            <h3 id={"mongo-cursor-name-#{id}"}>
              Cursor {id}
              <small :if={@collection.generation > 1} data-mongo-generation>G{cursor.generation}</small>
            </h3>
            <span class="mongo-status"><i aria-hidden="true"></i>{status(cursor)}</span>
            <div class="mongo-handler">
              <button
                id={"mongo-deduplicate-#{id}"}
                type="button"
                role="switch"
                aria-checked={to_string(!!cursor[:deduplicate])}
                aria-label={"Deduplicar por ID no cursor #{id}"}
                phx-click="deduplicate"
                phx-value-cursor={id}
                phx-value-enabled={to_string(!cursor[:deduplicate])}
                phx-target={@myself}
              ><i aria-hidden="true"></i>Deduplicar por ID</button>
            </div>
          </div>
          <div class="mongo-position">
            <div class="mongo-position-name">
              <span>Checkpoint</span>
              <strong data-mongo-checkpoint>{checkpoint(cursor)}</strong>
            </div>
            <div class="mongo-track" aria-hidden="true">
              <i
                data-expired={to_string(!MongoLab.token_valid?(@lab, cursor))}
                data-kind={if cursor.invalidate, do: "invalidate", else: "write"}
                style={"--mongo-position: #{position(@lab, cursor.checkpoint)}%"}
              ></i>
            </div>
            <small data-mongo-pending>{progress(cursor, @lab)}</small>
          </div>
          <dl class="mongo-result">
            <div>
              <dt>Efeitos</dt><dd data-mongo-effects>{cursor.effects}</dd>
            </div>
            <div>
              <dt>Repetidos</dt><dd
                data-mongo-duplicates
                data-present={to_string(cursor.duplicates > 0)}
              >
                {cursor.duplicates}
              </dd>
            </div>
          </dl>
          <div class="mongo-commands">
            <button
              id={"mongo-link-#{id}"}
              class="mongo-action"
              type="button"
              phx-click="cursor"
              phx-target={@myself}
              phx-value-cursor={id}
              phx-value-action={action(cursor)}
              aria-label={"#{action_label(cursor)} · cursor #{id}"}
              disabled={action(cursor) == :start_after && !@lab.online}
            >{action_label(cursor)}</button>
            <button
              :if={cursor.status == :invalidated || (cursor.status == :offline && cursor.invalidate)}
              id={"mongo-try-resume-#{id}"}
              class="mongo-test-resume"
              type="button"
              phx-click="cursor"
              phx-target={@myself}
              phx-value-cursor={id}
              phx-value-action="resume"
              disabled={!@lab.online}
              aria-label={"Testar resumeAfter · cursor #{id}"}
            >Testar resumeAfter</button>
            <button
              :if={cursor.status not in [:invalidated, :lost]}
              id={"mongo-fail-#{id}"}
              class="mongo-fault"
              type="button"
              phx-click="cursor"
              phx-target={@myself}
              phx-value-cursor={id}
              phx-value-action="fail"
              disabled={cursor.status != :live}
              aria-pressed={to_string(cursor.fail_next)}
              aria-label={"Cair após o efeito · cursor #{id}"}
            >{if cursor.fail_next, do: "Queda agendada", else: "Cair após o efeito"}</button>
          </div>
          <p :if={cursor.status == :invalidated} class="mongo-finding" data-mongo-invalidation>
            <b>{checkpoint(cursor)} encerrou o cursor da geração {cursor.invalidate}.</b>
            {if MongoLab.token_valid?(@lab, cursor),
              do: "O token está retido. startAfter abre um novo stream depois desse evento.",
              else:
                "O evento já saiu do oplog. startAfter também precisa dele para localizar a retomada."}
          </p>
          <p :if={cursor.attempt == :rejected} class="mongo-finding" role="status" data-mongo-attempt>
            resumeAfter recusado. Esse método não reabre um stream fechado por invalidate.
          </p>
          <p
            :if={cursor.attempt == :started && cursor.status == :live}
            class="mongo-saved"
            role="status"
            data-mongo-attempt
          >
            startAfter abriu um novo stream. As próximas escritas observadas pertencem à geração {cursor.generation}.
          </p>
          <p :if={cursor.status == :lost} class="mongo-finding">
            {if cursor.attempt == :expired,
              do: "startAfter não localizou o token de invalidate.",
              else: "O histórico necessário saiu do oplog."} Reabrir no fim pula {@lab.head -
              cursor.checkpoint} posições sem checkpoint.
          </p>
          <p
            :if={cursor.last_crash && cursor.checkpoint < cursor.last_crash && cursor.status != :lost}
            class="mongo-finding"
          >
            O efeito de <b>{change(cursor.last_crash)}</b>
            já aconteceu. O último checkpoint continua em <b>{token(cursor.checkpoint)}</b>.
          </p>
          <p :if={(cursor[:prevented] || 0) > 0} class="mongo-saved">
            A chave gravada com o efeito evitou <b data-mongo-prevented>{cursor.prevented}</b>
            {if cursor.prevented == 1, do: "execução repetida", else: "execuções repetidas"} neste destino.
          </p>
          <p :if={cursor.skipped > 0} class="mongo-skipped">
            Posições puladas ao reabrir no fim: <b>{cursor.skipped}</b>.
          </p>
        </section>
      </div>
      <details class="mongo-method" phx-mounted={Phoenix.LiveView.JS.ignore_attributes("open")}>
        <summary>Como o ensaio representa o MongoDB</summary>
        <p>
          Uma escrita confirmada pela maioria gera uma mudança. M e T numeram a mudança e seu token opaco no desenho. No MongoDB, o token de cada evento está em <code>_id</code>.
        </p>
        <p>
          Para uma escrita de dados, o handler aplica o efeito e depois salva o token. Ao receber invalidate, a aplicação guarda o token de encerramento. Ao reabrir,
          <code>resumeAfter</code>
          precisa localizar essa posição no oplog. O ensaio mede a janela em mudanças. Em uma implantação, ela depende de espaço, carga de escrita e retenção configurada.
        </p>
        <p>
          <code>drop</code>
          produz <code>invalidate</code>
          no stream da coleção. O nome pode ser reutilizado, mas a coleção recriada recebe outro UUID. G1 e G2 representam essas identidades. O modelo associa o token de invalidate à fronteira entre escritas de dados. O intervalo é limitado pela mesma janela didática. O drop e a recriação são metadados e não incrementam os efeitos do handler.
        </p>
        <p>
          Com deduplicação, o destino grava o efeito e a chave do ID juntos. A releitura consulta essa chave. Ativar a proteção depois de um efeito sem chave só protege execuções futuras.
        </p>
        <a
          href="https://www.mongodb.com/docs/manual/changestreams/#resumeafter-for-change-streams"
          target="_blank"
          rel="noreferrer"
        >Retomar um change stream ↗</a>
        <a
          href="https://www.mongodb.com/docs/manual/core/replica-set-oplog/"
          target="_blank"
          rel="noreferrer"
        >Janela do oplog ↗</a>
        <a
          href="https://www.mongodb.com/docs/manual/reference/change-events/invalidate/"
          target="_blank"
          rel="noreferrer"
        >Evento invalidate ↗</a>
        <a
          href="https://www.mongodb.com/docs/manual/core/databases-and-collections/#unique-identifiers"
          target="_blank"
          rel="noreferrer"
        >Identidade de uma coleção ↗</a>
      </details>
    </section>
    """
  end

  defp status(%{status: :invalidated}), do: "Stream invalidado"
  defp status(%{status: :lost}), do: "Histórico insuficiente"
  defp status(%{status: :offline, invalidate: n}) when is_integer(n), do: "Retomada pendente"
  defp status(%{status: :offline, enabled: false}), do: "Desconectado"
  defp status(%{status: :offline}), do: "Conexão geral cortada"
  defp status(_), do: "Conectado"

  defp action(%{status: :invalidated}), do: :start_after
  defp action(%{status: :offline, invalidate: n}) when is_integer(n), do: :start_after
  defp action(%{status: :lost}), do: :fresh
  defp action(%{enabled: false}), do: :resume
  defp action(_), do: :pause

  defp action_label(cursor) do
    case action(cursor) do
      :start_after -> "Abrir com startAfter"
      :fresh -> "Reabrir no fim"
      :resume -> "Retomar do token"
      :pause -> "Desconectar"
    end
  end

  defp retained(lab), do: max(0, lab.head - lab.oldest + 1)

  defp position(%{head: 0}, _checkpoint), do: 0
  defp position(%{oldest: oldest}, checkpoint) when checkpoint < oldest, do: 0
  defp position(%{head: head}, head), do: 100

  defp position(lab, checkpoint),
    do: round(100 * (checkpoint - lab.oldest) / (lab.head - lab.oldest))

  defp progress(cursor, lab) do
    lag = lab.head - cursor.checkpoint

    cond do
      !MongoLab.token_valid?(lab, cursor) ->
        "Token fora da janela · #{lag} por confirmar"

      lag == 0 ->
        "Em dia"

      lag == 1 ->
        "1 mudança por confirmar"

      true ->
        "#{lag} mudanças por confirmar"
    end
  end

  defp checkpoint(%{invalidate: n}) when is_integer(n), do: Collection.token_label(n)
  defp checkpoint(cursor), do: token(cursor.checkpoint)

  defp token(0), do: "Início"
  defp token(n), do: "T" <> String.pad_leading(Integer.to_string(n), 3, "0")
  defp change(n), do: "M" <> String.pad_leading(Integer.to_string(n), 3, "0")
end
