defmodule PulseMQ.JSON do
  @moduledoc """
  Lightweight JSON encoder/decoder backed by Erlang/OTP's built-in `:json` module.
  """

  @spec encode!(term()) :: binary()
  def encode!(term) do
    term
    |> normalize()
    |> :json.encode()
    |> IO.iodata_to_binary()
  end

  @spec encode(term()) :: {:ok, binary()} | {:error, String.t()}
  def encode(term) do
    {:ok, encode!(term)}
  rescue
    e -> {:error, "JSON encode error: #{Exception.message(e)}"}
  end

  @spec decode(binary()) :: {:ok, term()} | {:error, String.t()}
  def decode(binary) when is_binary(binary) do
    {:ok, :json.decode(binary)}
  rescue
    _ -> {:error, "Invalid JSON payload"}
  catch
    _, _ -> {:error, "Invalid JSON payload"}
  end

  defp normalize(value) when is_map(value) do
    Map.new(value, fn {k, v} ->
      key = if is_atom(k), do: Atom.to_string(k), else: to_string(k)
      {key, normalize(v)}
    end)
  end

  defp normalize(value) when is_list(value), do: Enum.map(value, &normalize/1)
  defp normalize(true), do: true
  defp normalize(false), do: false
  defp normalize(nil), do: :null
  defp normalize(value) when is_atom(value), do: Atom.to_string(value)
  defp normalize(value), do: value
end
