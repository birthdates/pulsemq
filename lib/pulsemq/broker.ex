defmodule PulseMQ.Broker do
  @moduledoc """
  Core PulseMQ broker GenServer coordinating topics, partitions, consumer groups,
  dead-letter queues (DLQ), transform hooks, live SSE subscribers, and metrics.
  """

  use GenServer

  alias PulseMQ.{Config, Hooks, JSON, Partition, TopicMatcher}

  @throughput_buckets 60

  def start_link(opts \\ []) do
    name = Keyword.get(opts, :name, __MODULE__)
    GenServer.start_link(__MODULE__, opts, name: name)
  end

  # Public API
  def create_topic(name, opts \\ %{}, server \\ __MODULE__),
    do: GenServer.call(server, {:create_topic, name, opts})

  def delete_topic(name, server \\ __MODULE__),
    do: GenServer.call(server, {:delete_topic, name})

  def list_topics(server \\ __MODULE__),
    do: GenServer.call(server, :list_topics)

  def update_topic_hooks(topic, hook_ids, server \\ __MODULE__),
    do: GenServer.call(server, {:update_topic_hooks, topic, hook_ids})

  def compact_topic(topic, server \\ __MODULE__),
    do: GenServer.call(server, {:compact_topic, topic})

  def publish(topic, payload, opts \\ %{}, server \\ __MODULE__),
    do: GenServer.call(server, {:publish, topic, payload, opts})

  def read_messages(topic, opts \\ %{}, server \\ __MODULE__),
    do: GenServer.call(server, {:read_messages, topic, opts})

  def match_topics(pattern, server \\ __MODULE__),
    do: GenServer.call(server, {:match_topics, pattern})

  def create_group(group, topic, server \\ __MODULE__),
    do: GenServer.call(server, {:create_group, group, topic})

  def delete_group(group, server \\ __MODULE__),
    do: GenServer.call(server, {:delete_group, group})

  def list_groups(server \\ __MODULE__),
    do: GenServer.call(server, :list_groups)

  def commit_offset(group, topic, partition, offset, server \\ __MODULE__),
    do: GenServer.call(server, {:commit_offset, group, topic, partition, offset})

  def reset_group(group, position \\ :earliest, server \\ __MODULE__),
    do: GenServer.call(server, {:reset_group, group, position})

  def send_to_dlq(topic, payload, reason, opts \\ %{}, server \\ __MODULE__),
    do: GenServer.call(server, {:send_to_dlq, topic, payload, reason, opts})

  def list_dlq(server \\ __MODULE__),
    do: GenServer.call(server, :list_dlq)

  def replay_dlq(id, server \\ __MODULE__),
    do: GenServer.call(server, {:replay_dlq, id})

  def purge_dlq(server \\ __MODULE__),
    do: GenServer.call(server, :purge_dlq)

  def get_stats(server \\ __MODULE__),
    do: GenServer.call(server, :get_stats)

  def get_config(server \\ __MODULE__),
    do: GenServer.call(server, :get_config)

  def update_config(patch, server \\ __MODULE__),
    do: GenServer.call(server, {:update_config, patch})

  def subscribe(pid \\ self(), server \\ __MODULE__),
    do: GenServer.call(server, {:subscribe, pid})

  def unsubscribe(pid \\ self(), server \\ __MODULE__),
    do: GenServer.call(server, {:unsubscribe, pid})

  # GenServer Callbacks
  @impl true
  def init(opts) do
    data_dir = Keyword.get(opts, :data_dir, Path.expand("data"))
    persist? = Keyword.get(opts, :persist, true)
    if persist?, do: File.mkdir_p!(data_dir)

    config = if persist?, do: Config.load(data_dir), else: Config.defaults()
    meta = if persist?, do: load_meta(data_dir), else: %{}

    state = %{
      data_dir: data_dir,
      persist?: persist?,
      config: config,
      topics: %{},
      groups: Map.get(meta, "groups", %{}),
      dlq: Map.get(meta, "dlq", []),
      subscribers: MapSet.new(),
      started_at_ms: System.system_time(:millisecond),
      total_produced: 0,
      total_consumed: 0,
      total_dlq: length(Map.get(meta, "dlq", [])),
      throughput_history: List.duplicate(0, @throughput_buckets),
      current_sec_count: 0,
      current_sec: System.system_time(:second)
    }

    # Restore persisted topics
    topics =
      meta
      |> Map.get("topics", %{})
      |> Enum.reduce(%{}, fn {name, t_meta}, acc ->
        count = Map.get(t_meta, "partitions", 3)
        pids = start_partitions(name, count, data_dir, persist?)

        Map.put(acc, name, %{
          name: name,
          partitions: pids,
          partition_count: count,
          retention_ms: Map.get(t_meta, "retention_ms", 86_400_000),
          hooks: Map.get(t_meta, "hooks", ["timestamp_enricher"]),
          created_at_ms: Map.get(t_meta, "created_at_ms", System.system_time(:millisecond)),
          rr_counter: 0
        })
      end)

    state = %{state | topics: topics}

    if Process.whereis(PulseMQ.Broker) == nil or Keyword.get(opts, :tick, true) do
      :timer.send_interval(1_000, :tick)
    end

    {:ok, state}
  end

  @impl true
  def handle_call({:create_topic, name, opts}, _from, state) do
    name = String.trim(to_string(name))

    cond do
      not valid_topic_name?(name) ->
        {:reply, {:error, "Topic name must match [a-zA-Z0-9._-] (1-64 chars)"}, state}

      Map.has_key?(state.topics, name) ->
        {:reply, {:error, "Topic '#{name}' already exists"}, state}

      true ->
        count = parse_positive_int(Map.get(opts, "partitions") || Map.get(opts, :partitions), 3, 1, 16)
        retention = parse_positive_int(Map.get(opts, "retention_ms") || Map.get(opts, :retention_ms), 86_400_000, 1_000, 604_800_000)
        hooks =
          (Map.get(opts, "hooks") || Map.get(opts, :hooks) || ["timestamp_enricher"])
          |> Enum.filter(&Hooks.valid?/1)

        pids = start_partitions(name, count, state.data_dir, state.persist?)

        topic = %{
          name: name,
          partitions: pids,
          partition_count: count,
          retention_ms: retention,
          hooks: hooks,
          created_at_ms: System.system_time(:millisecond),
          rr_counter: 0
        }

        new_state = %{state | topics: Map.put(state.topics, name, topic)}
        persist_meta(new_state)
        broadcast(new_state, "topic_created", serialize_topic(topic))
        {:reply, {:ok, serialize_topic(topic)}, new_state}
    end
  end

  def handle_call({:delete_topic, name}, _from, state) do
    case Map.pop(state.topics, name) do
      {nil, _} ->
        {:reply, {:error, "Topic '#{name}' not found"}, state}

      {topic, rest} ->
        Enum.each(topic.partitions, fn pid ->
          if Process.alive?(pid), do: GenServer.stop(pid, :normal)
        end)

        if state.persist? do
          File.rm_rf(Path.join([state.data_dir, "topics", name]))
        end

        groups =
          state.groups
          |> Enum.reject(fn {_g, info} -> info["topic"] == name end)
          |> Map.new()

        new_state = %{state | topics: rest, groups: groups}
        persist_meta(new_state)
        broadcast(new_state, "topic_deleted", %{"name" => name})
        {:reply, :ok, new_state}
    end
  end

  def handle_call(:list_topics, _from, state) do
    list =
      state.topics
      |> Map.values()
      |> Enum.sort_by(& &1.name)
      |> Enum.map(&serialize_topic/1)

    {:reply, list, state}
  end

  def handle_call({:update_topic_hooks, name, hook_ids}, _from, state) do
    case Map.get(state.topics, name) do
      nil ->
        {:reply, {:error, "Topic '#{name}' not found"}, state}

      topic ->
        valid = Enum.filter(List.wrap(hook_ids), &Hooks.valid?/1)
        updated = %{topic | hooks: valid}
        new_state = %{state | topics: Map.put(state.topics, name, updated)}
        persist_meta(new_state)
        {:reply, {:ok, serialize_topic(updated)}, new_state}
    end
  end

  def handle_call({:compact_topic, name}, _from, state) do
    case Map.get(state.topics, name) do
      nil ->
        {:reply, {:error, "Topic '#{name}' not found"}, state}

      topic ->
        removed =
          Enum.reduce(topic.partitions, 0, fn pid, acc ->
            {:ok, r} = Partition.compact(pid)
            acc + r
          end)

        {:reply, {:ok, %{"topic" => name, "removed" => removed}}, state}
    end
  end

  def handle_call({:publish, topic_name, payload, opts}, _from, state) do
    case Map.get(state.topics, topic_name) do
      nil ->
        {:reply, {:error, "Topic '#{topic_name}' not found"}, state}

      topic ->
        key = to_string(Map.get(opts, "key") || Map.get(opts, :key) || "")
        headers = Map.get(opts, "headers") || Map.get(opts, :headers) || %{}
        explicit_partition = Map.get(opts, "partition") || Map.get(opts, :partition)

        raw = %{
          "key" => key,
          "payload" => payload,
          "headers" => headers
        }

        transformed = Hooks.apply_hooks(raw, topic.hooks)

        {part_idx, next_rr} =
          cond do
            is_integer(explicit_partition) and explicit_partition >= 0 and
                explicit_partition < topic.partition_count ->
              {explicit_partition, topic.rr_counter}

            transformed["key"] != "" ->
              {:erlang.phash2(transformed["key"], topic.partition_count), topic.rr_counter}

            true ->
              {rem(topic.rr_counter, topic.partition_count), topic.rr_counter + 1}
          end

        pid = Enum.at(topic.partitions, part_idx)
        {:ok, msg} = Partition.append(pid, transformed)

        updated_topic = %{topic | rr_counter: next_rr}
        now_sec = System.system_time(:second)

        {history, sec_count, sec} =
          roll_throughput(state.throughput_history, state.current_sec_count, state.current_sec, now_sec)

        new_state = %{
          state
          | topics: Map.put(state.topics, topic_name, updated_topic),
            total_produced: state.total_produced + 1,
            throughput_history: history,
            current_sec_count: sec_count + 1,
            current_sec: sec
        }

        broadcast(new_state, "message", msg)
        {:reply, {:ok, msg}, new_state}
    end
  end

  def handle_call({:read_messages, topic_name, opts}, _from, state) do
    case Map.get(state.topics, topic_name) do
      nil ->
        {:reply, {:error, "Topic '#{topic_name}' not found"}, state}

      topic ->
        from_offset = parse_int(Map.get(opts, "from_offset") || Map.get(opts, :from_offset), 0)
        limit = parse_positive_int(Map.get(opts, "limit") || Map.get(opts, :limit), 50, 1, 500)
        partition_filter = Map.get(opts, "partition") || Map.get(opts, :partition)
        search = (Map.get(opts, "q") || Map.get(opts, :q) || "") |> to_string() |> String.downcase()

        pids =
          case partition_filter do
            p when is_integer(p) and p >= 0 and p < topic.partition_count ->
              [Enum.at(topic.partitions, p)]

            _ ->
              topic.partitions
          end

        messages =
          pids
          |> Enum.flat_map(fn pid ->
            {:ok, msgs} = Partition.read(pid, from_offset, limit)
            msgs
          end)
          |> maybe_filter_search(search)
          |> Enum.sort_by(& &1["timestamp_ms"], :desc)
          |> Enum.take(limit)

        new_state = %{state | total_consumed: state.total_consumed + length(messages)}
        {:reply, {:ok, messages}, new_state}
    end
  end

  def handle_call({:match_topics, pattern}, _from, state) do
    matches =
      state.topics
      |> Map.keys()
      |> Enum.filter(&TopicMatcher.match?(pattern, &1))
      |> Enum.sort()

    {:reply, matches, state}
  end

  def handle_call({:create_group, group_name, topic_name}, _from, state) do
    group_name = String.trim(to_string(group_name))

    cond do
      group_name == "" ->
        {:reply, {:error, "Consumer group name cannot be empty"}, state}

      not Map.has_key?(state.topics, topic_name) ->
        {:reply, {:error, "Topic '#{topic_name}' not found"}, state}

      Map.has_key?(state.groups, group_name) ->
        {:reply, {:error, "Consumer group '#{group_name}' already exists"}, state}

      true ->
        topic = state.topics[topic_name]

        offsets =
          0..(topic.partition_count - 1)
          |> Map.new(fn p -> {Integer.to_string(p), 0} end)

        info = %{
          "name" => group_name,
          "topic" => topic_name,
          "offsets" => offsets,
          "updated_at_ms" => System.system_time(:millisecond)
        }

        new_state = %{state | groups: Map.put(state.groups, group_name, info)}
        persist_meta(new_state)
        {:reply, {:ok, enrich_group(info, state.topics)}, new_state}
    end
  end

  def handle_call({:delete_group, group_name}, _from, state) do
    case Map.pop(state.groups, group_name) do
      {nil, _} ->
        {:reply, {:error, "Consumer group '#{group_name}' not found"}, state}

      {_, rest} ->
        new_state = %{state | groups: rest}
        persist_meta(new_state)
        {:reply, :ok, new_state}
    end
  end

  def handle_call(:list_groups, _from, state) do
    list =
      state.groups
      |> Map.values()
      |> Enum.sort_by(& &1["name"])
      |> Enum.map(&enrich_group(&1, state.topics))

    {:reply, list, state}
  end

  def handle_call({:commit_offset, group_name, topic_name, partition, offset}, _from, state) do
    case Map.get(state.groups, group_name) do
      nil ->
        {:reply, {:error, "Consumer group '#{group_name}' not found"}, state}

      info ->
        if info["topic"] != topic_name do
          {:reply, {:error, "Group '#{group_name}' is subscribed to '#{info["topic"]}', not '#{topic_name}'"}, state}
        else
          offsets = Map.put(info["offsets"], Integer.to_string(partition), max(0, offset))
          updated = %{info | "offsets" => offsets, "updated_at_ms" => System.system_time(:millisecond)}
          new_state = %{state | groups: Map.put(state.groups, group_name, updated)}
          persist_meta(new_state)
          {:reply, {:ok, enrich_group(updated, state.topics)}, new_state}
        end
    end
  end

  def handle_call({:reset_group, group_name, position}, _from, state) do
    case Map.get(state.groups, group_name) do
      nil ->
        {:reply, {:error, "Consumer group '#{group_name}' not found"}, state}

      info ->
        topic = Map.get(state.topics, info["topic"])

        offsets =
          if topic == nil do
            info["offsets"]
          else
            0..(topic.partition_count - 1)
            |> Map.new(fn p ->
              off =
                case position do
                  :latest -> Partition.latest_offset(Enum.at(topic.partitions, p))
                  "latest" -> Partition.latest_offset(Enum.at(topic.partitions, p))
                  _ -> 0
                end

              {Integer.to_string(p), off}
            end)
          end

        updated = %{info | "offsets" => offsets, "updated_at_ms" => System.system_time(:millisecond)}
        new_state = %{state | groups: Map.put(state.groups, group_name, updated)}
        persist_meta(new_state)
        {:reply, {:ok, enrich_group(updated, state.topics)}, new_state}
    end
  end

  def handle_call({:send_to_dlq, topic, payload, reason, opts}, _from, state) do
    entry = %{
      "id" => :crypto.strong_rand_bytes(6) |> Base.encode16(case: :lower),
      "topic" => topic,
      "key" => to_string(Map.get(opts, "key") || Map.get(opts, :key) || ""),
      "payload" => payload,
      "reason" => to_string(reason),
      "attempts" => Map.get(opts, "attempts") || Map.get(opts, :attempts) || 3,
      "failed_at_ms" => System.system_time(:millisecond)
    }

    dlq = Enum.take([entry | state.dlq], 200)
    new_state = %{state | dlq: dlq, total_dlq: state.total_dlq + 1}
    persist_meta(new_state)
    broadcast(new_state, "dlq", entry)
    {:reply, {:ok, entry}, new_state}
  end

  def handle_call(:list_dlq, _from, state) do
    {:reply, state.dlq, state}
  end

  def handle_call({:replay_dlq, id}, _from, state) do
    case Enum.split_with(state.dlq, &(&1["id"] == id)) do
      {[], _} ->
        {:reply, {:error, "DLQ entry '#{id}' not found"}, state}

      {[entry | _], rest} ->
        case Map.get(state.topics, entry["topic"]) do
          nil ->
            {:reply, {:error, "Target topic '#{entry["topic"]}' no longer exists"}, state}

          topic ->
            attrs = %{
              "key" => entry["key"],
              "payload" => entry["payload"],
              "headers" => %{"x-dlq-replayed" => "true", "x-dlq-id" => id}
            }

            transformed = Hooks.apply_hooks(attrs, topic.hooks)
            pid = Enum.at(topic.partitions, :erlang.phash2(transformed["key"], topic.partition_count))
            {:ok, msg} = Partition.append(pid, transformed)
            new_state = %{state | dlq: rest, total_produced: state.total_produced + 1}
            persist_meta(new_state)
            broadcast(new_state, "message", msg)
            {:reply, {:ok, msg}, new_state}
        end
    end
  end

  def handle_call(:purge_dlq, _from, state) do
    new_state = %{state | dlq: []}
    persist_meta(new_state)
    {:reply, :ok, new_state}
  end

  def handle_call(:get_stats, _from, state) do
    uptime_s = max(1, div(System.system_time(:millisecond) - state.started_at_ms, 1_000))
    mem = :erlang.memory()
    topics_list = state.topics |> Map.values() |> Enum.map(&serialize_topic/1)

    total_messages =
      topics_list
      |> Enum.map(& &1["total_messages"])
      |> Enum.sum()

    stats = %{
      "uptime_seconds" => uptime_s,
      "topic_count" => map_size(state.topics),
      "group_count" => map_size(state.groups),
      "total_messages" => total_messages,
      "total_produced" => state.total_produced,
      "total_consumed" => state.total_consumed,
      "dlq_count" => length(state.dlq),
      "throughput_history" => state.throughput_history,
      "current_rps" => List.last(state.throughput_history) || 0,
      "memory_mb" => Float.round(mem[:total] / (1024 * 1024), 2),
      "process_count" => length(Process.list()),
      "elixir_version" => System.version(),
      "otp_release" => List.to_string(:erlang.system_info(:otp_release))
    }

    {:reply, stats, state}
  end

  def handle_call(:get_config, _from, state) do
    {:reply, state.config, state}
  end

  def handle_call({:update_config, patch}, _from, state) do
    allowed = Map.take(patch, ["theme", "demo_enabled", "default_retention_ms", "default_partitions"])
    updated = Map.merge(state.config, allowed)
    if state.persist?, do: Config.save(state.data_dir, updated)
    {:reply, {:ok, updated}, %{state | config: updated}}
  end

  def handle_call({:subscribe, pid}, _from, state) do
    Process.monitor(pid)
    {:reply, :ok, %{state | subscribers: MapSet.put(state.subscribers, pid)}}
  end

  def handle_call({:unsubscribe, pid}, _from, state) do
    {:reply, :ok, %{state | subscribers: MapSet.delete(state.subscribers, pid)}}
  end

  @impl true
  def handle_info(:tick, state) do
    now_sec = System.system_time(:second)

    {history, sec_count, sec} =
      roll_throughput(state.throughput_history, state.current_sec_count, state.current_sec, now_sec)

    new_state = %{state | throughput_history: history, current_sec_count: sec_count, current_sec: sec}
    {:noreply, new_state}
  end

  def handle_info({:DOWN, _ref, :process, pid, _reason}, state) do
    {:noreply, %{state | subscribers: MapSet.delete(state.subscribers, pid)}}
  end

  def handle_info(_, state), do: {:noreply, state}

  # Helpers
  defp start_partitions(topic_name, count, data_dir, persist?) do
    for i <- 0..(count - 1) do
      {:ok, pid} =
        Partition.start_link(
          topic: topic_name,
          id: i,
          data_dir: data_dir,
          persist: persist?
        )

      pid
    end
  end

  defp serialize_topic(topic) do
    part_stats = Enum.map(topic.partitions, &Partition.stats/1)
    total = part_stats |> Enum.map(& &1["total_count"]) |> Enum.sum()

    %{
      "name" => topic.name,
      "partition_count" => topic.partition_count,
      "retention_ms" => topic.retention_ms,
      "hooks" => topic.hooks,
      "total_messages" => total,
      "partitions" => part_stats,
      "created_at_ms" => topic.created_at_ms
    }
  end

  defp enrich_group(info, topics) do
    topic = Map.get(topics, info["topic"])

    partition_lag =
      if topic == nil do
        []
      else
        0..(topic.partition_count - 1)
        |> Enum.map(fn p ->
          latest = Partition.latest_offset(Enum.at(topic.partitions, p))
          committed = Map.get(info["offsets"], Integer.to_string(p), 0)
          %{"partition" => p, "committed" => committed, "latest" => latest, "lag" => max(0, latest - committed)}
        end)
      end

    total_lag = partition_lag |> Enum.map(& &1["lag"]) |> Enum.sum()

    info
    |> Map.put("partition_lag", partition_lag)
    |> Map.put("total_lag", total_lag)
  end

  defp roll_throughput(history, count, last_sec, now_sec) do
    diff = now_sec - last_sec

    cond do
      diff <= 0 ->
        {history, count, last_sec}

      diff == 1 ->
        {Enum.take(history ++ [count], -@throughput_buckets), 0, now_sec}

      true ->
        zeros = List.duplicate(0, min(diff - 1, @throughput_buckets))
        {Enum.take(history ++ [count | zeros], -@throughput_buckets), 0, now_sec}
    end
  end

  defp maybe_filter_search(messages, ""), do: messages

  defp maybe_filter_search(messages, q) do
    Enum.filter(messages, fn msg ->
      text =
        (to_string(msg["key"]) <> " " <> JSON.encode!(msg["payload"]))
        |> String.downcase()

      String.contains?(text, q)
    end)
  end

  defp broadcast(state, event, data) do
    Enum.each(state.subscribers, fn pid ->
      send(pid, {:pulsemq_event, event, data})
    end)
  end

  defp persist_meta(%{persist?: false}), do: :ok

  defp persist_meta(state) do
    File.mkdir_p!(state.data_dir)
    path = Path.join(state.data_dir, "broker_meta.json")

    topics_meta =
      Map.new(state.topics, fn {name, t} ->
        {name,
         %{
           "partitions" => t.partition_count,
           "retention_ms" => t.retention_ms,
           "hooks" => t.hooks,
           "created_at_ms" => t.created_at_ms
         }}
      end)

    meta = %{
      "topics" => topics_meta,
      "groups" => state.groups,
      "dlq" => state.dlq
    }

    File.write!(path, JSON.encode!(meta))
  end

  defp load_meta(data_dir) do
    path = Path.join(data_dir, "broker_meta.json")

    case File.read(path) do
      {:ok, content} ->
        case JSON.decode(content) do
          {:ok, map} when is_map(map) -> map
          _ -> %{}
        end

      {:error, _} ->
        %{}
    end
  end

  defp valid_topic_name?(name) do
    byte_size(name) >= 1 and byte_size(name) <= 64 and Regex.match?(~r/^[a-zA-Z0-9._-]+$/, name)
  end

  defp parse_positive_int(val, default, min_v, max_v) when is_integer(val) do
    val |> max(min_v) |> min(max_v)
  rescue
    _ -> default
  end

  defp parse_positive_int(val, default, min_v, max_v) when is_binary(val) do
    case Integer.parse(val) do
      {n, _} -> n |> max(min_v) |> min(max_v)
      :error -> default
    end
  end

  defp parse_positive_int(_, default, _, _), do: default

  defp parse_int(val, _default) when is_integer(val), do: max(0, val)

  defp parse_int(val, default) when is_binary(val) do
    case Integer.parse(val) do
      {n, _} -> max(0, n)
      :error -> default
    end
  end

  defp parse_int(_, default), do: default
end
