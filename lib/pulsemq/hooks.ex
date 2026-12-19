defmodule PulseMQ.Hooks do
  @moduledoc """
  Extensible message transformation hook pipeline.

  Built-in hooks can be enabled or disabled per topic at runtime:
    * `timestamp_enricher` — adds `processed_at` ISO-8601 header if missing
    * `pii_redactor` — masks sensitive keys (`email`, `password`, `token`, `ssn`, `card`)
    * `schema_tagger` — stamps `x-schema-version` and payload size metadata
    * `key_normalizer` — lowercases and trims routing keys
  """

  @catalog [
    %{
      "id" => "timestamp_enricher",
      "name" => "Timestamp Enricher",
      "description" => "Adds an ISO-8601 x-processed-at header to every ingested message."
    },
    %{
      "id" => "pii_redactor",
      "name" => "PII Redactor",
      "description" => "Masks sensitive JSON fields (email, password, token, ssn, card)."
    },
    %{
      "id" => "schema_tagger",
      "name" => "Schema Tagger",
      "description" => "Stamps x-schema-version and x-payload-bytes headers."
    },
    %{
      "id" => "key_normalizer",
      "name" => "Key Normalizer",
      "description" => "Trims and lowercases the message routing key."
    }
  ]

  @sensitive_keys MapSet.new(["email", "password", "token", "ssn", "card", "secret", "api_key"])

  @spec catalog() :: [map()]
  def catalog, do: @catalog

  @spec valid?(String.t()) :: boolean()
  def valid?(id), do: Enum.any?(@catalog, &(&1["id"] == id))

  @spec apply_hooks(map(), [String.t()]) :: map()
  def apply_hooks(msg, []), do: msg

  def apply_hooks(msg, hook_ids) do
    Enum.reduce(hook_ids, msg, fn id, acc -> apply_one(id, acc) end)
  end

  defp apply_one("timestamp_enricher", msg) do
    headers = Map.get(msg, "headers", %{})
    ts = DateTime.utc_now() |> DateTime.truncate(:millisecond) |> DateTime.to_iso8601()
    Map.put(msg, "headers", Map.put_new(headers, "x-processed-at", ts))
  end

  defp apply_one("pii_redactor", msg) do
    payload = redact(Map.get(msg, "payload"))
    Map.put(msg, "payload", payload)
  end

  defp apply_one("schema_tagger", msg) do
    headers = Map.get(msg, "headers", %{})
    size = msg |> Map.get("payload") |> PulseMQ.JSON.encode!() |> byte_size()

    new_headers =
      headers
      |> Map.put("x-schema-version", "1.0")
      |> Map.put("x-payload-bytes", Integer.to_string(size))

    Map.put(msg, "headers", new_headers)
  end

  defp apply_one("key_normalizer", msg) do
    key =
      case Map.get(msg, "key") do
        k when is_binary(k) -> k |> String.trim() |> String.downcase()
        other -> other
      end

    Map.put(msg, "key", key)
  end

  defp apply_one(_, msg), do: msg

  defp redact(map) when is_map(map) do
    Map.new(map, fn {k, v} ->
      if MapSet.member?(@sensitive_keys, String.downcase(to_string(k))) do
        {k, "[REDACTED]"}
      else
        {k, redact(v)}
      end
    end)
  end

  defp redact(list) when is_list(list), do: Enum.map(list, &redact/1)
  defp redact(other), do: other
end
