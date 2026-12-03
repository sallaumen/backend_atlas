defmodule BackendAtlas.Capacity.SqsLab do
  @moduledoc """
  Uma sonda acompanha um ID de negócio da fonte até o fim do processamento
  dos seus recibos. Há duas vagas para handlers concorrentes. Uma assinatura
  SNS encaminha para uma fila Standard. A corrida é determinística e local.
  """
  alias BackendAtlas.Capacity.SqsFifo

  defstruct second: 0,
            fifo: nil,
            started: 0,
            online: true,
            sample: nil,
            status: :waiting,
            visibility: 4,
            work: 2,
            max_receives: 3,
            handler: :healthy,
            heartbeat: false,
            subscription: :allowed,
            attempts: [],
            receipts: [],
            lease_until: nil,
            receives: 0,
            effects: 0,
            deletes: 0,
            expired: 0,
            sns_dlq: 0,
            sqs_dlq: 0,
            recent: [],
            finished: nil

  def new(room),
    do: %__MODULE__{
      second: room.second,
      started: room.second,
      online: room.online,
      fifo: SqsFifo.new(room)
    }

  def fifo(lab), do: Map.get(lab, :fifo) || SqsFifo.new(lab)

  def advance(lab, room) do
    group_lab = SqsFifo.advance(fifo(lab), room)
    lab |> advance_probe(room) |> Map.put(:fifo, group_lab)
  end

  defp advance_probe(%{online: true} = lab, %{online: false} = room) do
    state = Enum.reduce(lab.receipts, lab, &finish(&2, &1.number, :interrupted))
    state = if lab.receipts == [], do: state, else: note(state, :disconnect)
    advance_probe(%{state | online: false, receipts: []}, room)
  end

  defp advance_probe(%{second: second} = lab, %{second: second} = room),
    do: %{lab | online: room.online}

  defp advance_probe(lab, room) do
    %{lab | second: room.second, online: room.online}
    |> sample(room)
    |> complete_handlers()
    |> renew_lease()
    |> expire()
    |> receive_copy(room)
    |> close()
  end

  def command(lab, {:fifo, command}), do: Map.put(lab, :fifo, SqsFifo.command(fifo(lab), command))

  def command(lab, {:visibility, value}) when value in [1, 2, 4, 8],
    do: %{lab | visibility: value}

  def command(lab, {:work, value}) when value in [1, 2, 4, 8], do: %{lab | work: value}

  def command(lab, {:max_receives, value}) when value in [2, 3, 5],
    do: %{lab | max_receives: value}

  def command(lab, {:heartbeat, on}) when is_boolean(on), do: Map.put(lab, :heartbeat, on)

  def command(lab, {:handler, mode}) when mode in [:healthy, :broken], do: %{lab | handler: mode}

  def command(lab, {:subscription, mode}) when mode in [:allowed, :denied],
    do: %{lab | subscription: mode}

  def command(lab, _), do: lab

  defp sample(lab, %{window_ids: [%{id: id} | _]}) do
    if lab.status == :waiting or (lab.finished && lab.second - lab.finished >= 3) do
      %{
        lab
        | sample: id,
          status: :visible,
          receives: 0,
          effects: 0,
          deletes: 0,
          expired: 0,
          receipts: [],
          lease_until: nil,
          finished: nil
      }
      |> Map.put(:attempts, [])
      |> deliver_subscription()
    else
      lab
    end
  end

  defp sample(lab, _room), do: lab

  defp deliver_subscription(%{subscription: :denied} = lab) do
    %{lab | status: :sns_dlq, sns_dlq: lab.sns_dlq + 1}
    |> note(:sns_dlq)
  end

  defp deliver_subscription(lab), do: note(lab, :enqueue)

  defp complete_handlers(lab) do
    {done, working} = Enum.split_with(lab.receipts, &(&1.due <= lab.second))
    Enum.reduce(done, %{lab | receipts: working}, &finish_receipt/2)
  end

  defp finish_receipt(receipt, %{handler: :broken} = lab),
    do: lab |> finish(receipt.number, :failed) |> note(:handler_failed, receipt.number)

  defp finish_receipt(receipt, lab) do
    lab = %{lab | effects: lab.effects + 1}

    if lab.status == :inflight and receipt.number == lab.receives and
         receipt.expires >= lab.second do
      %{lab | status: :deleted, deletes: lab.deletes + 1, lease_until: nil}
      |> finish(receipt.number, :deleted)
      |> note(:deleted)
    else
      lab |> finish(receipt.number, :stale) |> note(:stale, receipt.number)
    end
  end

  defp renew_lease(
         %{heartbeat: true, status: :inflight, lease_until: deadline, second: now} = lab
       )
       when deadline - now == 1 and lab.visibility > 1 do
    case Enum.find(lab.receipts, &(&1.number == lab.receives and &1.due > deadline)) do
      nil ->
        lab

      receipt ->
        expires = now + lab.visibility

        %{
          lab
          | lease_until: expires,
            receipts: extend_receipt(lab.receipts, receipt.number, expires)
        }
        |> Map.put(
          :attempts,
          extend_receipt(Map.get(lab, :attempts, []), receipt.number, expires)
        )
        |> note(:extend)
    end
  end

  defp renew_lease(lab), do: lab

  defp extend_receipt(records, number, expires) do
    Enum.map(records, fn
      %{number: ^number} = receipt -> %{receipt | expires: expires}
      other -> other
    end)
  end

  defp expire(%{status: :inflight, lease_until: deadline, second: now} = lab)
       when deadline <= now do
    %{lab | status: :visible, expired: lab.expired + 1, lease_until: nil} |> note(:expire)
  end

  defp expire(lab), do: lab

  defp receive_copy(%{status: :visible} = lab, %{online: true} = room) do
    slots = min(2, room.workers)

    cond do
      room.consumer_rate == 0 or length(lab.receipts) >= slots ->
        lab

      lab.receives >= lab.max_receives ->
        %{lab | status: :sqs_dlq, sqs_dlq: lab.sqs_dlq + 1} |> note(:sqs_dlq)

      true ->
        number = lab.receives + 1
        expires = lab.second + lab.visibility
        occupied = MapSet.new(lab.receipts, & &1.worker)
        worker = Enum.find(1..slots, &(not MapSet.member?(occupied, &1)))

        receipt = %{
          number: number,
          worker: worker,
          start: lab.second,
          initial_expiry: expires,
          due: lab.second + lab.work,
          expires: expires
        }

        %{
          lab
          | receives: number,
            status: :inflight,
            lease_until: expires,
            receipts: lab.receipts ++ [receipt]
        }
        |> Map.put(
          :attempts,
          Map.get(lab, :attempts, []) ++
            [Map.merge(receipt, %{outcome: :running, finished_at: nil})]
        )
        |> note(:receive)
    end
  end

  defp receive_copy(lab, _room), do: lab

  defp finish(lab, number, outcome) do
    attempts =
      Enum.map(Map.get(lab, :attempts, []), fn
        %{number: ^number} = attempt -> %{attempt | outcome: outcome, finished_at: lab.second}
        other -> other
      end)

    Map.put(lab, :attempts, attempts)
  end

  defp close(%{status: status, receipts: [], finished: nil} = lab)
       when status in [:deleted, :sqs_dlq, :sns_dlq], do: %{lab | finished: lab.second}

  defp close(lab), do: lab

  defp note(lab, event), do: note(lab, event, lab.receives)

  defp note(lab, event, number) do
    entry = %{second: lab.second, id: lab.sample, event: event, receipt: number}
    %{lab | recent: Enum.take([entry | lab.recent], 18)}
  end
end
