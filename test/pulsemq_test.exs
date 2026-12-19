defmodule PulseMQTest do
  use ExUnit.Case, async: false

  alias PulseMQ.{Broker, Hooks, TopicMatcher, WAL}

  setup do
    dir = Path.join(System.tmp_dir!(), "pulsemq_test_#{System.unique_integer([:positive])}")
    File.mkdir_p!(dir)
    name = :"broker_#{System.unique_integer([:positive])}"
    {:ok, pid} = Broker.start_link(name: name, data_dir: dir, persist: true, tick: false)

    on_exit(fn ->
      if Process.alive?(pid), do: GenServer.stop(pid)
      File.rm_rf!(dir)
    end)

    %{broker: name, dir: dir}
  end

  test "topic matcher supports AMQP-style wildcards" do
    assert TopicMatcher.match?("orders.*", "orders.created")
    refute TopicMatcher.match?("orders.*", "orders.eu.created")
    assert TopicMatcher.match?("orders.#", "orders.eu.created")
    assert TopicMatcher.match?("orders.#", "orders")
    assert TopicMatcher.match?("*.settled", "payments.settled")
    refute TopicMatcher.match?("payments.*", "orders.created")
  end

  test "WAL persists records with CRC32 and skips corrupted frames", %{dir: dir} do
    path = Path.join(dir, "test.wal")
    {:ok, io} = WAL.open(path)
    :ok = WAL.append(io, %{"offset" => 0, "payload" => %{"a" => 1}})
    :ok = WAL.append(io, %{"offset" => 1, "payload" => %{"a" => 2}})
    File.close(io)

    {:ok, recs, bad} = WAL.replay(path)
    assert length(recs) == 2
    assert bad == 0

    # Append truncated garbage bytes
    File.write!(path, <<999::32, 0::32, "corrupt">>, [:append])
    {:ok, recs2, bad2} = WAL.replay(path)
    assert length(recs2) == 2
    assert bad2 == 1
  end

  test "hooks enrich timestamps, redact PII, tag schema, and normalize keys" do
    msg = %{
      "key" => "  USER-42 ",
      "payload" => %{"email" => "a@b.com", "card" => "4242", "ok" => true},
      "headers" => %{}
    }

    out =
      Hooks.apply_hooks(msg, [
        "timestamp_enricher",
        "pii_redactor",
        "schema_tagger",
        "key_normalizer"
      ])

    assert out["key"] == "user-42"
    assert out["payload"]["email"] == "[REDACTED]"
    assert out["payload"]["card"] == "[REDACTED]"
    assert out["payload"]["ok"] == true
    assert is_binary(out["headers"]["x-processed-at"])
    assert out["headers"]["x-schema-version"] == "1.0"
  end

  test "topic lifecycle, publish, read, search, and compaction", %{broker: b} do
    {:ok, t} = Broker.create_topic("orders.events", %{"partitions" => 2, "hooks" => ["key_normalizer"]}, b)
    assert t["name"] == "orders.events"
    assert t["partition_count"] == 2

    assert {:error, _} = Broker.create_topic("orders.events", %{}, b)
    assert {:error, _} = Broker.create_topic("bad topic!", %{}, b)

    {:ok, m1} = Broker.publish("orders.events", %{"status" => "created"}, %{"key" => "K1"}, b)
    {:ok, m2} = Broker.publish("orders.events", %{"status" => "shipped"}, %{"key" => "K1"}, b)
    assert m1["partition"] == m2["partition"]
    assert m1["key"] == "k1"

    {:ok, msgs} = Broker.read_messages("orders.events", %{"q" => "shipped"}, b)
    assert length(msgs) == 1
    assert hd(msgs)["payload"]["status"] == "shipped"

    {:ok, %{"removed" => removed}} = Broker.compact_topic("orders.events", b)
    assert removed == 1

    assert :ok = Broker.delete_topic("orders.events", b)
    assert {:error, _} = Broker.delete_topic("orders.events", b)
  end

  test "consumer groups track offsets and lag", %{broker: b} do
    {:ok, _} = Broker.create_topic("events.log", %{"partitions" => 1, "hooks" => []}, b)
    {:ok, _} = Broker.publish("events.log", %{"n" => 1}, %{}, b)
    {:ok, _} = Broker.publish("events.log", %{"n" => 2}, %{}, b)
    {:ok, _} = Broker.publish("events.log", %{"n" => 3}, %{}, b)

    {:ok, g} = Broker.create_group("workers", "events.log", b)
    assert g["total_lag"] == 3

    {:ok, g2} = Broker.commit_offset("workers", "events.log", 0, 2, b)
    assert g2["total_lag"] == 1

    {:ok, g3} = Broker.reset_group("workers", :latest, b)
    assert g3["total_lag"] == 0

    {:ok, g4} = Broker.reset_group("workers", :earliest, b)
    assert g4["total_lag"] == 3
  end

  test "dead letter queue supports enqueue, replay, and purge", %{broker: b} do
    {:ok, _} = Broker.create_topic("payments.settled", %{"partitions" => 1}, b)
    {:ok, entry} = Broker.send_to_dlq("payments.settled", %{"tx" => 1}, "timeout", %{}, b)
    assert length(Broker.list_dlq(b)) == 1

    {:ok, replayed} = Broker.replay_dlq(entry["id"], b)
    assert replayed["headers"]["x-dlq-replayed"] == "true"
    assert Broker.list_dlq(b) == []

    {:ok, _} = Broker.send_to_dlq("payments.settled", %{"tx" => 2}, "err", %{}, b)
    assert :ok = Broker.purge_dlq(b)
    assert Broker.list_dlq(b) == []
  end
end
