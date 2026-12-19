defmodule PulseMQ.TopicMatcher do
  @moduledoc """
  AMQP-style wildcard topic matching.

  Supports:
    * `*` — matches exactly one dot-separated segment
    * `#` — matches zero or more dot-separated segments
  """

  @spec match?(String.t(), String.t()) :: boolean()
  def match?(pattern, topic) when is_binary(pattern) and is_binary(topic) do
    p_parts = String.split(pattern, ".")
    t_parts = String.split(topic, ".")
    do_match(p_parts, t_parts)
  end

  defp do_match([], []), do: true
  defp do_match(["#"], _), do: true
  defp do_match(["#" | p_rest], []), do: do_match(p_rest, [])

  defp do_match(["#" | p_rest] = p, [_ | t_rest] = t) do
    do_match(p_rest, t) or do_match(p, t_rest)
  end

  defp do_match(["*" | p_rest], [_ | t_rest]), do: do_match(p_rest, t_rest)
  defp do_match([seg | p_rest], [seg | t_rest]), do: do_match(p_rest, t_rest)
  defp do_match(_, _), do: false
end
