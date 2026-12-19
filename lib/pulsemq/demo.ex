defmodule PulseMQ.Demo do
  @moduledoc """
  Seeds realistic demo topics, consumer groups, DLQ entries, and emits live
  background events so the console feels alive on first launch.
  """

  use GenServer

  alias PulseMQ.Broker

  @demo_topics [
    {"orders.events", %{"partitions" => 4, "hooks" => ["timestamp_enricher", "schema_tagger"]}},
    {"payments.settled", %{"partitions" => 3, "hooks" => ["timestamp_enricher", "pii_redactor"]}},
    {"users.activity", %{"partitions" => 3, "hooks" => ["timestamp_enricher", "key_normalizer"]}},
    {"system.alerts", %{"partitions" => 2, "hooks" => ["timestamp_enricher"]}}
  ]

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @spec seed() :: :ok
  def seed do
    existing = Broker.list_topics() |> Enum.map(& &1["name"]) |> MapSet.new()

    if MapSet.size(existing) == 0 do
      Enum.each(@demo_topics, fn {name, opts} ->
        Broker.create_topic(name, opts)
      end)

      # Seed initial messages
      for i <- 1..12 do
        Broker.publish("orders.events", %{
          "order_id" => "ORD-#{1000 + i}",
          "customer" => Enum.random(["alice", "bob", "carol", "dave"]),
          "total_usd" => Float.round(19.99 + :rand.uniform() * 180, 2),
          "status" => Enum.random(["created", "packed", "shipped"])
        }, %{"key" => "order-#{rem(i, 4)}"})
      end

      for i <- 1..8 do
        Broker.publish("payments.settled", %{
          "tx_id" => "TX-#{5000 + i}",
          "amount" => Float.round(10.0 + :rand.uniform() * 250, 2),
          "currency" => "USD",
          "email" => "buyer#{i}@example.com",
          "card" => "4242-XXXX-XXXX-4242"
        }, %{"key" => "acct-#{rem(i, 3)}"})
      end

      for i <- 1..10 do
        Broker.publish("users.activity", %{
          "user_id" => "u_#{100 + i}",
          "action" => Enum.random(["login", "view_item", "add_to_cart", "checkout"]),
          "region" => Enum.random(["us-east", "us-west", "eu-central"])
        }, %{"key" => "USER-#{rem(i, 5)}"})
      end

      for i <- 1..4 do
        Broker.publish("system.alerts", %{
          "service" => Enum.random(["billing-api", "ingest-worker", "auth-edge"]),
          "severity" => Enum.random(["info", "warn"]),
          "message" => "Latency p95 within SLO (#{12 + i * 3}ms)"
        }, %{"key" => "srv-#{i}"})
      end

      # Seed consumer groups with realistic lag
      Broker.create_group("fulfillment-workers", "orders.events")
      Broker.commit_offset("fulfillment-workers", "orders.events", 0, 2)
      Broker.commit_offset("fulfillment-workers", "orders.events", 1, 1)

      Broker.create_group("ledger-sync", "payments.settled")
      Broker.commit_offset("ledger-sync", "payments.settled", 0, 2)

      Broker.create_group("analytics-sink", "users.activity")

      # Seed DLQ entries
      Broker.send_to_dlq(
        "payments.settled",
        %{"tx_id" => "TX-ERR-901", "amount" => -12.50, "currency" => "USD"},
        "Validation failed: amount must be positive",
        %{"key" => "acct-err", "attempts" => 3}
      )

      Broker.send_to_dlq(
        "orders.events",
        %{"order_id" => "ORD-ERR-404", "customer" => "unknown"},
        "Downstream timeout after 3 retries (HTTP 504)",
        %{"key" => "order-err", "attempts" => 3}
      )
    end

    :ok
  end

  @impl true
  def init(_opts) do
    seed()
    :timer.send_interval(1_500, :emit)
    {:ok, %{tick: 0}}
  end

  @impl true
  def handle_info(:emit, state) do
    cfg = Broker.get_config()

    if Map.get(cfg, "demo_enabled", true) do
      emit_random_event(state.tick)
    end

    {:noreply, %{state | tick: state.tick + 1}}
  end

  defp emit_random_event(tick) do
    topics = Broker.list_topics() |> Enum.map(& &1["name"])

    cond do
      "orders.events" in topics and rem(tick, 2) == 0 ->
        Broker.publish("orders.events", %{
          "order_id" => "ORD-#{2000 + tick}",
          "customer" => Enum.random(["alice", "bob", "carol", "dave", "eve"]),
          "total_usd" => Float.round(15.0 + :rand.uniform() * 220, 2),
          "status" => Enum.random(["created", "validated", "packed", "shipped"])
        }, %{"key" => "order-#{rem(tick, 4)}"})

      "users.activity" in topics and rem(tick, 3) == 0 ->
        Broker.publish("users.activity", %{
          "user_id" => "u_#{100 + rem(tick, 25)}",
          "action" => Enum.random(["login", "search", "view_item", "add_to_cart"]),
          "region" => Enum.random(["us-east", "us-west", "eu-central", "ap-south"])
        }, %{"key" => "USER-#{rem(tick, 5)}"})

      "payments.settled" in topics ->
        Broker.publish("payments.settled", %{
          "tx_id" => "TX-#{8000 + tick}",
          "amount" => Float.round(9.99 + :rand.uniform() * 140, 2),
          "currency" => "USD",
          "email" => "customer#{tick}@example.com"
        }, %{"key" => "acct-#{rem(tick, 3)}"})

      true ->
        :ok
    end
  end
end
