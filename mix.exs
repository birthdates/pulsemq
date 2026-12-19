defmodule PulseMQ.MixProject do
  use Mix.Project

  @version "0.1.0"
  @source_url "https://github.com/birthdates/pulsemq"

  def project do
    [
      app: :pulsemq,
      version: @version,
      elixir: "~> 1.17",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      escript: escript(),
      name: "PulseMQ",
      source_url: @source_url,
      description:
        "A lightweight, persistent event streaming & message broker in pure Elixir with WAL storage, consumer groups, DLQ, transform hooks, and a live web console."
    ]
  end

  def application do
    [
      extra_applications: [:logger, :crypto],
      mod: {PulseMQ.Application, []}
    ]
  end

  defp escript do
    [
      main_module: PulseMQ.CLI,
      name: "pulsemq"
    ]
  end

  defp deps do
    []
  end
end
