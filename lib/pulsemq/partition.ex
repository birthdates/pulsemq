defmodule PulseMQ.Partition do
  @moduledoc """
  GenServer managing a single append-only topic partition with WAL durability,
  offset sequencing, TTL filtering, and log compaction.
  """

  use GenServer

  alias PulseMQ.WAL

  @max_memory_messages 2_000

  def start_link(opts) do
    GenServer.start_link(__MODULE__, opts)
  end

  def append(pid, record), do: GenServer.call(pid, {:append, record})
  def read(pid, from_offset, limit), do: GenServer.call(pid, {:read, from_offset, limit})
  def latest_offset(pid), do: GenServer.call(pid, :latest_offset)
  def stats(pid), do: GenServer.call(pid, :stats)
  def compact(pid), do: GenServer.call(pid, :compact)
  def truncate(pid), do: GenServer.call(pid, :truncate)

  @impl true
  def init(opts) do
    topic = Keyword.fetch!(opts, :topic)
    id = Keyword.fetch!(opts, :id)
    data_dir = Keyword.fetch!(opts, :data_dir)
    persist? = Keyword.get(opts, :persist, true)

    wal_path = Path.join([data_dir, "topics", topic, "partition-#{id}.wal"])

    {records, corrupted, io} =
      if persist? do
        {:ok, recs, bad} = WAL.replay(wal_path)
        {:ok, handle} = WAL.open(wal_path)
        {recs, bad, handle}
      else
        {[], 0, nil}
      end

    next_offset =
      case List.last(records) do
        %{"offset" => off} when is_integer(off) -> off + 1
        _ -> 0
      end

    trimmed = Enum.take(records, -@max_memory_messages)

    state = %{
      topic: topic,
      id: id,
      wal_path: wal_path,
      io: io,
      persist?: persist?,
      messages: trimmed,
      next_offset: next_offset,
      total_count: length(records),
      corrupted_recovered: corrupted,
      bytes_written: 0
    }

    {:ok, state}
  end

  @impl true
  def handle_call({:append, attrs}, _from, state) do
    offset = state.next_offset
    now_ms = System.system_time(:millisecond)

    msg = %{
      "id" => generate_id(),
      "topic" => state.topic,
      "partition" => state.id,
      "offset" => offset,
      "key" => Map.get(attrs, "key", ""),
      "payload" => Map.get(attrs, "payload"),
      "headers" => Map.get(attrs, "headers", %{}),
      "timestamp_ms" => Map.get(attrs, "timestamp_ms", now_ms)
    }

    if state.persist? and state.io != nil do
      :ok = WAL.append(state.io, msg)
    end

    bytes = msg |> PulseMQ.JSON.encode!() |> byte_size()

    messages =
      if length(state.messages) >= @max_memory_messages do
        tl(state.messages) ++ [msg]
      else
        state.messages ++ [msg]
      end

    new_state = %{
      state
      | messages: messages,
        next_offset: offset + 1,
        total_count: state.total_count + 1,
        bytes_written: state.bytes_written + bytes
    }

    {:reply, {:ok, msg}, new_state}
  end

  def handle_call({:read, from_offset, limit}, _from, state) do
    result =
      state.messages
      |> Enum.filter(fn m -> m["offset"] >= from_offset end)
      |> Enum.take(limit)

    {:reply, {:ok, result}, state}
  end

  def handle_call(:latest_offset, _from, state) do
    {:reply, state.next_offset, state}
  end

  def handle_call(:stats, _from, state) do
    oldest =
      case state.messages do
        [first | _] -> first["offset"]
        [] -> state.next_offset
      end

    {:reply,
     %{
       "partition" => state.id,
       "next_offset" => state.next_offset,
       "oldest_offset" => oldest,
       "retained_count" => length(state.messages),
       "total_count" => state.total_count,
       "corrupted_recovered" => state.corrupted_recovered,
       "bytes_written" => state.bytes_written
     }, state}
  end

  def handle_call(:compact, _from, state) do
    # Keep only the latest message per non-empty key; preserve keyless messages
    {compacted_rev, _seen} =
      state.messages
      |> Enum.reverse()
      |> Enum.reduce({[], MapSet.new()}, fn msg, {acc, seen} ->
        key = msg["key"]

        cond do
          key == nil or key == "" ->
            {[msg | acc], seen}

          MapSet.member?(seen, key) ->
            {acc, seen}

          true ->
            {[msg | acc], MapSet.put(seen, key)}
        end
      end)

    removed = length(state.messages) - length(compacted_rev)

    if state.persist? do
      if state.io != nil, do: File.close(state.io)
      :ok = WAL.rewrite(state.wal_path, compacted_rev)
      {:ok, new_io} = WAL.open(state.wal_path)
      {:reply, {:ok, removed}, %{state | messages: compacted_rev, io: new_io}}
    else
      {:reply, {:ok, removed}, %{state | messages: compacted_rev}}
    end
  end

  def handle_call(:truncate, _from, state) do
    if state.persist? do
      if state.io != nil, do: File.close(state.io)
      :ok = WAL.rewrite(state.wal_path, [])
      {:ok, new_io} = WAL.open(state.wal_path)

      {:reply, :ok,
       %{state | messages: [], io: new_io, total_count: 0, bytes_written: 0}}
    else
      {:reply, :ok, %{state | messages: [], total_count: 0, bytes_written: 0}}
    end
  end

  @impl true
  def terminate(_reason, %{io: io}) when io != nil do
    File.close(io)
    :ok
  end

  def terminate(_reason, _state), do: :ok

  defp generate_id do
    :crypto.strong_rand_bytes(8) |> Base.encode16(case: :lower)
  end
end
