defmodule PulseMQ.Config do
  @moduledoc """
  Persistent local JSON configuration stored in `<data_dir>/config.json`.
  """

  @default_config %{
    "theme" => "obsidian",
    "demo_enabled" => true,
    "default_retention_ms" => 86_400_000,
    "default_partitions" => 3
  }

  @spec load(Path.t()) :: map()
  def load(data_dir) do
    path = Path.join(data_dir, "config.json")

    case File.read(path) do
      {:ok, content} ->
        case PulseMQ.JSON.decode(content) do
          {:ok, map} when is_map(map) -> Map.merge(@default_config, map)
          _ -> @default_config
        end

      {:error, _} ->
        @default_config
    end
  end

  @spec save(Path.t(), map()) :: :ok | {:error, term()}
  def save(data_dir, config) do
    File.mkdir_p!(data_dir)
    path = Path.join(data_dir, "config.json")
    File.write(path, PulseMQ.JSON.encode!(config))
  end

  @spec defaults() :: map()
  def defaults, do: @default_config
end
