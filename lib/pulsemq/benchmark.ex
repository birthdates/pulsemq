defmodule PulseMQ.Benchmark do
  @moduledoc """
  Reproducible throughput, latency, and memory benchmark for PulseMQ.
  """

  alias PulseMQ.Broker

  @spec run(non_neg_integer()) :: map()
  def run(count \\ 25_000) do
    IO.puts("\n=== PulseMQ Benchmark (#{count} messages, pure Elixir/OTP) ===")

    {:ok, bench_broker} =
      Broker.start_link(name: :pulsemq_bench, data_dir: "/tmp/pulsemq_bench_#{System.unique_integer([:positive])}", persist: false, tick: false)

    {:ok, _} = Broker.create_topic("bench.stream", %{"partitions" => 4, "hooks" => []}, bench_broker)

    payload = %{"sensor" => "temp-1", "value" => 23.4, "unit" => "C"}
    mem_before = :erlang.memory(:total)

    t0 = System.monotonic_time(:microsecond)

    latencies =
      for i <- 1..count do
        s = System.monotonic_time(:microsecond)
        {:ok, _} = Broker.publish("bench.stream", payload, %{"key" => "k-#{rem(i, 16)}"}, bench_broker)
        System.monotonic_time(:microsecond) - s
      end

    elapsed_us = max(1, System.monotonic_time(:microsecond) - t0)
    elapsed_ms = Float.round(elapsed_us / 1_000, 2)
    throughput = trunc(count / (elapsed_us / 1_000_000))

    sorted = Enum.sort(latencies)
    p50 = percentile(sorted, 50)
    p95 = percentile(sorted, 95)
    p99 = percentile(sorted, 99)

    mem_after = :erlang.memory(:total)
    mem_delta_mb = Float.round((mem_after - mem_before) / (1024 * 1024), 2)

    GenServer.stop(bench_broker)

    results = %{
      count: count,
      elapsed_ms: elapsed_ms,
      throughput_msg_s: throughput,
      p50_us: p50,
      p95_us: p95,
      p99_us: p99,
      mem_delta_mb: mem_delta_mb
    }

    IO.puts("  Messages:    #{count}")
    IO.puts("  Elapsed:     #{elapsed_ms} ms")
    IO.puts("  Throughput:  #{throughput} msg/s")
    IO.puts("  Latency p50: #{p50} us | p95: #{p95} us | p99: #{p99} us")
    IO.puts("  BEAM delta:  #{mem_delta_mb} MB")
    IO.puts("  OTP / Elixir: #{:erlang.system_info(:otp_release)} / #{System.version()}\n")

    results
  end

  defp percentile([], _), do: 0

  defp percentile(sorted, pct) do
    idx = trunc(length(sorted) * pct / 100) |> max(0) |> min(length(sorted) - 1)
    Enum.at(sorted, idx)
  end
end
