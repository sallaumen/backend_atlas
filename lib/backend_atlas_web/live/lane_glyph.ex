defmodule BackendAtlasWeb.LaneGlyph do
  @moduledoc false
  use Phoenix.Component

  attr :type, :atom, required: true

  def glyph(assigns) do
    ~H"""
    <g class={"instrument-shape shape-#{@type}"} stroke-linecap="round" stroke-linejoin="round">
      <%= case @type do %>
        <% :producer -> %>
          <rect class="glyph-body" x="-22" y="-16" width="44" height="32" rx="5" />
          <path class="glyph-fill" d="M-22-10h44v4h-44z" />
          <path class="glyph-ink" d="m-13 0 5 4-5 4m11 0h9" />
        <% :topic -> %>
          <g class="glyph-ink"><path d="M-17 0H-6q4 0 7-4l6-8h10M-3 0h20M-6 0q4 0 7 4l6 8h10" /></g>
          <circle class="glyph-solid" cx="-19" cy="0" r="4" />
          <g class="glyph-body">
            <circle cx="19" cy="-12" r="4" /><circle cx="19" cy="0" r="4" /><circle
              cx="19"
              cy="12"
              r="4"
            />
          </g>
        <% :queue -> %>
          <path class="glyph-ink" d="M-14-17h34v24m-39-19h34v24" />
          <rect class="glyph-body" x="-24" y="-7" width="34" height="23" rx="3" />
          <path class="glyph-ink" d="m-20-2 13 8L6-2" />
        <% :exchange -> %>
          <path class="glyph-body" d="m0-23 23 23L0 23-23 0z" />
          <path class="glyph-ink" d="M-11 2h7l7-8h6m-12 7 6 6h6" />
        <% :partition -> %>
          <rect class="glyph-body" x="-25" y="-12" width="50" height="24" rx="3" />
          <path class="glyph-ink" d="M-12-12v24M0-12v24m13-24v24" />
          <path class="glyph-fill" d="M-22-8h6V8h-6z" />
        <% :database -> %>
          <path class="glyph-body" d="M-19-12c0-8 38-8 38 0v24c0 9-38 9-38 0z" />
          <ellipse class="glyph-fill" cy="-12" rx="19" ry="6" />
          <path class="glyph-ink" d="M-19-12c0 8 38 8 38 0M-19 0c0 8 38 8 38 0" />
        <% :stream -> %>
          <g class="glyph-body">
            <rect x="-20" y="-18" width="40" height="8" rx="2" /><rect
              x="-20"
              y="-4"
              width="40"
              height="8"
              rx="2"
            /><rect x="-20" y="10" width="40" height="8" rx="2" />
          </g>
          <path class="glyph-ink" d="M-14-14h7m-7 14h7m-7 14h7" />
        <% :channel -> %>
          <circle class="glyph-solid" r="4" />
          <path
            class="glyph-ink"
            d="M-9-10q-9 10 0 20m18-20q9 10 0 20M-15-16q-15 16 0 32m30-32q15 16 0 32"
          />
        <% type when type in [:consumer, :offline] -> %>
          <rect class="glyph-body" x="-21" y="-17" width="42" height="29" rx="4" />
          <path class="glyph-ink" d="M0 13v6m-10 1h20" />
          <path :if={type == :consumer} class="glyph-ink" d="m-9-2 6 6 12-12" />
          <path :if={type == :offline} class="glyph-ink" d="m-6-8 12 12m0-12L-6 4" />
      <% end %>
    </g>
    """
  end
end
