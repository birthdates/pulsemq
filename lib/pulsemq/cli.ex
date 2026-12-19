defmodule PulseMQ.CLI do
  @moduledoc """
  Command-line interface for PulseMQ (`mix escript.build` -> `./pulsemq`).
  """

  def main(args) do
    case args do
      ["bench"] ->
        {:ok, _} = Application.ensure_all_started(:pulsemq)
        PulseMQ.Benchmark.run(25_000)

      ["bench", n] ->
        {:ok, _} = Application.ensure_all_started(:pulsemq)
        PulseMQ.Benchmark.run(String.to_integer(n))

      ["stats"] ->
        {:ok, _} = Application.ensure_all_started(:pulsemq)
        IO.puts(PulseMQ.JSON.encode!(PulseMQ.Broker.get_stats()))

      ["help"] ->
        print_help()

      _ ->
        {:ok, _} = Application.ensure_all_started(:pulsemq)
        port = String.to_integer(System.get_env("PORT", "4040"))
        IO.puts("PulseMQ running at http://localhost:#{port}  (Ctrl+C to stop)")
        Process.sleep(:infinity)
    end
  end

  defp print_help do
    IO.puts("""
    PulseMQ — Pure Elixir Event Streaming & Message Broker

    Usage:
      pulsemq              Start broker & web console (default port 4040)
      pulsemq bench [N]    Run reproducible benchmark (default N=25000)
      pulsemq stats        Print broker runtime stats as JSON
      pulsemq help         Show this help message
    """)
  end
end
