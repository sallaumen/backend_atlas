defmodule BackendAtlas.MixProject do
  use Mix.Project

  def project do
    [
      app: :backend_atlas,
      version: "0.1.0",
      elixir: "~> 1.20.0",
      listeners: [Phoenix.CodeReloader],
      start_permanent: Mix.env() == :prod,
      elixirc_options: [warnings_as_errors: true],
      deps: deps(),
      aliases: [
        quality: [
          "format --check-formatted",
          "compile --warnings-as-errors",
          "test --warnings-as-errors",
          "credo --strict",
          "dialyzer"
        ]
      ],
      dialyzer: [plt_add_apps: [:mix]]
    ]
  end

  def cli, do: [preferred_envs: [quality: :test]]

  def application do
    [mod: {BackendAtlas.Application, []}, extra_applications: [:logger, :crypto, :runtime_tools]]
  end

  defp deps do
    [
      {:phoenix, "~> 1.8.17"},
      {:phoenix_live_view, "~> 1.2.15"},
      {:phoenix_html, "~> 4.4"},
      {:bandit, "~> 1.15.0"},
      {:jason, "~> 1.4"},
      {:broadway, "~> 1.3"},
      {:broadway_rabbitmq, "~> 0.8.2"},
      {:broadway_kafka, "~> 0.7.2"},
      {:postgrex, "~> 0.21"},
      {:amqp, "~> 4.3.0"},
      {:brod, "~> 4.7.1"},
      {:credo, "~> 1.7.19", only: [:dev, :test], runtime: false},
      {:dialyxir, "~> 1.4.9", only: [:dev, :test], runtime: false}
    ]
  end
end
