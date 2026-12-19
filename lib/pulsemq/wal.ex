defmodule PulseMQ.WAL do
  @moduledoc """
  Append-only Write-Ahead Log with CRC32 checksum framing.

  Record binary format:
    <<payload_size::unsigned-big-32, crc32::unsigned-big-32, payload::binary>>
  """

  @spec open(Path.t()) :: {:ok, File.io_device()} | {:error, term()}
  def open(path) do
    path |> Path.dirname() |> File.mkdir_p!()
    File.open(path, [:append, :binary, :raw])
  end

  @spec append(File.io_device(), map()) :: :ok | {:error, term()}
  def append(io, record) when is_map(record) do
    payload = PulseMQ.JSON.encode!(record)
    crc = :erlang.crc32(payload)
    size = byte_size(payload)
    frame = <<size::unsigned-big-32, crc::unsigned-big-32, payload::binary>>
    :file.write(io, frame)
  end

  @spec replay(Path.t()) :: {:ok, [map()], non_neg_integer()}
  def replay(path) do
    case File.read(path) do
      {:ok, binary} ->
        {records, corrupted} = parse_frames(binary, [], 0)
        {:ok, Enum.reverse(records), corrupted}

      {:error, :enoent} ->
        {:ok, [], 0}

      {:error, _} ->
        {:ok, [], 0}
    end
  end

  @spec rewrite(Path.t(), [map()]) :: :ok | {:error, term()}
  def rewrite(path, records) do
    tmp = path <> ".tmp"
    tmp |> Path.dirname() |> File.mkdir_p!()

    {:ok, io} = File.open(tmp, [:write, :binary, :raw])

    try do
      Enum.each(records, fn rec ->
        :ok = append(io, rec)
      end)
    after
      File.close(io)
    end

    File.rename(tmp, path)
  end

  defp parse_frames(<<>>, acc, corrupted), do: {acc, corrupted}

  defp parse_frames(
         <<size::unsigned-big-32, crc::unsigned-big-32, rest::binary>>,
         acc,
         corrupted
       )
       when byte_size(rest) >= size do
    <<payload::binary-size(^size), tail::binary>> = rest

    if :erlang.crc32(payload) == crc do
      case PulseMQ.JSON.decode(payload) do
        {:ok, rec} when is_map(rec) ->
          parse_frames(tail, [rec | acc], corrupted)

        _ ->
          parse_frames(tail, acc, corrupted + 1)
      end
    else
      parse_frames(tail, acc, corrupted + 1)
    end
  end

  defp parse_frames(_truncated, acc, corrupted), do: {acc, corrupted + 1}
end
