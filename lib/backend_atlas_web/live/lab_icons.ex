defmodule BackendAtlasWeb.LabIcons do
  @moduledoc false
  use Phoenix.Component

  @paths %{
    download: "M12 3v12 m-4-4 4 4 4-4 M4 16v4h16v-4",
    atlas: "M3 17 11 3h3l8 14-4 3-6-11-5 9z M9.5 16h5",
    bench: "M3 5h18v14H3z M3 9h18 M9 9v10",
    timeline: "M6 3v18 M4 7h4 M4 14h4 M11 7h9 M11 14h6",
    book: "M3 4h6c2 0 3 1 3 2 0-1 1-2 3-2h6v15h-6c-2 0-3 1-3 2 0-1-1-2-3-2H3z M12 6v14",
    grid: "M3 3h7v7H3z M14 3h7v7h-7z M3 14h7v7H3z M14 14h7v7h-7z",
    chevron: "m8 10 4 4 4-4",
    right: "m9 6 6 6-6 6",
    next: "m4 5 10 7-10 7z M18 5v14",
    play: "m7 4 12 8-12 8z",
    pause: "M8 5v14 M16 5v14",
    reset: "M4 9a8 8 0 1 1 0 7 M4 4v5h5",
    undo: "m9 5-5 5 5 5 M4 10h9a6 6 0 0 1 6 6v3",
    arrow: "M3 12h17 m-5-5 5 5-5 5",
    external: "M13 4h7v7 M20 4 10 14 M10 5H5v14h14v-5",
    activity: "M2 12h5l3-7 4 14 3-7h5",
    fork: "M6 4v11a4 4 0 0 0 4 4h2 M6 10h7a4 4 0 0 0 4-4V4 M14 7l3-3 3 3",
    sliders: "M3 7h5m5 0h8 M3 17h10m5 0h3 M8 4h5v6H8z M13 14h5v6h-5z",
    layers: "m2 8 10-5 10 5-10 5z M3 12l9 5 9-5 M3 16l9 5 9-5",
    stream: "M3 6h17 M6 12h12 M3 18h17 M7 4v4 M13 10v4 M16 16v4",
    producer: "M3 4h18v14H3z M8 21h8 M12 18v3 M7 8l3 3-3 3 M13 14h4",
    consumer: "M3 4h18v14H3z M8 21h8 M12 18v3 M7 11h3l2-4 2 7 2-3h2",
    offline: "M3 5h3 M10 5h11v13h-2 M15 18H3V8 M8 21h8 M12 18v3 M2 2l20 20",
    topic: "M3 12h5l7-7 M8 12l7 7 M8 12h7 M15 3h6v4h-6z M15 10h6v4h-6z M15 17h6v4h-6z",
    queue: "M3 5h18v14H3z M7 9v6 M12 9v6 M17 9v6",
    exchange: "m12 2 10 10-10 10L2 12z M7 12h5l3-3 M12 12l3 3",
    partition: "M2 6h20v12H2z M7 6v12 M12 6v12 M17 6v12",
    database: "M3 6c0-5 18-5 18 0s-18 5-18 0z M3 6v12c0 5 18 5 18 0V6 M3 12c0 5 18 5 18 0",
    channel: "M10 4 7 20 M17 4l-3 16 M4 9h16 M3 15h16",
    clock: "M12 2a10 10 0 1 0 .01 0z M12 6v6l4 2",
    check: "m4 12 5 5L20 6",
    packet: "m3 7 9-5 9 5v10l-9 5-9-5z M3 7l9 5 9-5 M12 12v10"
  }

  attr :name, :atom, required: true
  attr :size, :integer, default: 18
  attr :class, :string, default: nil

  def icon(assigns) do
    assigns = assign(assigns, :path, Map.fetch!(@paths, assigns.name))

    ~H"""
    <svg
      width={@size}
      height={@size}
      viewBox="0 0 24 24"
      fill="none"
      stroke="currentColor"
      stroke-width="1.65"
      stroke-linecap="round"
      stroke-linejoin="round"
      aria-hidden="true"
      class={@class}
    >
      <path d={@path}></path>
    </svg>
    """
  end
end
