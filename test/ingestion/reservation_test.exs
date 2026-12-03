defmodule BackendAtlas.Ingestion.ReservationTest do
  use ExUnit.Case, async: true

  alias BackendAtlas.Ingestion.{Reservation, Sample}

  test "validates the versioned contract before issuing writes" do
    {_, _, body} = Sample.envelope("e-1", "ord-1", 100)
    assert {:valid, %{id: "e-1", order: "ord-1", units: 100}} == Reservation.decode(body)

    for {id, order, units, reason} <- [
          {"", "o", 1, :invalid_event_id},
          {"e", "o\n", 1, :invalid_order},
          {"e", "o", 0, :invalid_units},
          {"e", "o", 101, :invalid_units},
          {"e", "o", 1.0, :invalid_units}
        ] do
      {_, _, raw} = Sample.envelope(id, order, units)
      assert {:invalid, ^reason} = Reservation.decode(raw)
    end

    assert {:invalid, :invalid_json} = Reservation.decode(<<255>>)
    assert {:invalid, :unsupported_envelope} = Reservation.decode(~s({"v":2}))
  end

  test "retains a bounded prefix" do
    raw = :binary.copy("x", 16_385)
    assert {:invalid, :payload_too_large} = Reservation.decode(raw)
    assert byte_size(Reservation.preview(raw)) == 16_384
  end
end
