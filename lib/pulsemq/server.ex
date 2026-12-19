defmodule PulseMQ.Server do
  @moduledoc """
  Zero-dependency HTTP/1.1 + Server-Sent Events (SSE) server built on `:gen_tcp`.
  Serves the PulseMQ Web Console and JSON REST API.
  """

  use GenServer
  require Logger

  alias PulseMQ.{Broker, Hooks, JSON}

  def start_link(opts \\ []) do
    GenServer.start_link(__MODULE__, opts, name: __MODULE__)
  end

  @impl true
  def init(opts) do
    port = Keyword.get(opts, :port, 4040)

    case :gen_tcp.listen(port, [
           :binary,
           packet: :raw,
           active: false,
           reuseaddr: true,
           backlog: 128
         ]) do
      {:ok, socket} ->
        Logger.info("PulseMQ Console running at http://localhost:#{port}")
        Task.start_link(fn -> accept_loop(socket) end)
        {:ok, %{socket: socket, port: port}}

      {:error, reason} ->
        {:stop, {:listen_failed, reason}}
    end
  end

  defp accept_loop(listen_socket) do
    case :gen_tcp.accept(listen_socket) do
      {:ok, client} ->
        Task.start(fn -> handle_client(client) end)
        accept_loop(listen_socket)

      {:error, _closed} ->
        :ok
    end
  end

  defp handle_client(socket) do
    case read_request(socket) do
      {:ok, method, path, query, body} ->
        dispatch(socket, method, path, query, body)

      :error ->
        :gen_tcp.close(socket)
    end
  end

  defp read_request(socket) do
    case read_headers(socket, "") do
      {:ok, head, rest} ->
        [request_line | header_lines] = String.split(head, "\r\n")

        case String.split(request_line, " ") do
          [method, raw_path | _] ->
            {path, query} = parse_path_query(raw_path)
            content_length = parse_content_length(header_lines)
            body = read_body(socket, rest, content_length)
            {:ok, method, path, query, body}

          _ ->
            :error
        end

      :error ->
        :error
    end
  end

  defp read_headers(socket, acc) do
    case :binary.match(acc, "\r\n\r\n") do
      {pos, 4} ->
        <<head::binary-size(^pos), _::binary-size(4), rest::binary>> = acc
        {:ok, head, rest}

      :nomatch ->
        case :gen_tcp.recv(socket, 0, 5_000) do
          {:ok, data} when byte_size(acc) + byte_size(data) < 65_536 ->
            read_headers(socket, acc <> data)

          _ ->
            :error
        end
    end
  end

  defp read_body(_socket, rest, 0), do: rest

  defp read_body(_socket, rest, length) when byte_size(rest) >= length do
    binary_part(rest, 0, length)
  end

  defp read_body(socket, rest, length) do
    needed = length - byte_size(rest)

    case :gen_tcp.recv(socket, needed, 5_000) do
      {:ok, data} -> rest <> data
      _ -> rest
    end
  end

  defp parse_content_length(lines) do
    Enum.find_value(lines, 0, fn line ->
      case String.split(line, ":", parts: 2) do
        [k, v] ->
          if String.downcase(String.trim(k)) == "content-length" do
            case Integer.parse(String.trim(v)) do
              {n, _} -> max(0, n)
              :error -> 0
            end
          end

        _ ->
          nil
      end
    end)
  end

  defp parse_path_query(raw_path) do
    case String.split(raw_path, "?", parts: 2) do
      [path, q] -> {URI.decode(path), URI.decode_query(q)}
      [path] -> {URI.decode(path), %{}}
    end
  end

  # SSE stream
  defp dispatch(socket, "GET", "/api/stream", _query, _body) do
    headers =
      "HTTP/1.1 200 OK\r\n" <>
        "Content-Type: text/event-stream\r\n" <>
        "Cache-Control: no-cache\r\n" <>
        "Connection: keep-alive\r\n" <>
        "Access-Control-Allow-Origin: *\r\n\r\n"

    case :gen_tcp.send(socket, headers) do
      :ok ->
        Broker.subscribe(self())
        sse_loop(socket)
        Broker.unsubscribe(self())

      _ ->
        :ok
    end

    :gen_tcp.close(socket)
  end

  # Static UI
  defp dispatch(socket, "GET", "/", _query, _body), do: serve_static(socket, "index.html", "text/html; charset=utf-8")
  defp dispatch(socket, "GET", "/index.html", _query, _body), do: serve_static(socket, "index.html", "text/html; charset=utf-8")
  defp dispatch(socket, "GET", "/styles.css", _query, _body), do: serve_static(socket, "styles.css", "text/css; charset=utf-8")
  defp dispatch(socket, "GET", "/app.js", _query, _body), do: serve_static(socket, "app.js", "application/javascript; charset=utf-8")

  # API routes
  defp dispatch(socket, method, path, query, body) do
    {status, payload} = route_api(method, String.split(path, "/", trim: true), query, body)
    send_json(socket, status, payload)
  end

  defp route_api("GET", ["api", "stats"], _q, _b), do: {200, Broker.get_stats()}
  defp route_api("GET", ["api", "hooks"], _q, _b), do: {200, %{"hooks" => Hooks.catalog()}}
  defp route_api("GET", ["api", "config"], _q, _b), do: {200, Broker.get_config()}

  defp route_api("POST", ["api", "config"], _q, body) do
    case JSON.decode(body) do
      {:ok, map} when is_map(map) ->
        {:ok, cfg} = Broker.update_config(map)
        {200, cfg}

      _ ->
        {400, %{"error" => "Request body must be a JSON object"}}
    end
  end

  defp route_api("GET", ["api", "topics"], q, _b) do
    case Map.get(q, "pattern") do
      nil -> {200, %{"topics" => Broker.list_topics()}}
      "" -> {200, %{"topics" => Broker.list_topics()}}
      pat -> {200, %{"matches" => Broker.match_topics(pat), "topics" => Broker.list_topics()}}
    end
  end

  defp route_api("POST", ["api", "topics"], _q, body) do
    with {:ok, map} <- JSON.decode(body),
         name when is_binary(name) <- Map.get(map, "name"),
         {:ok, topic} <- Broker.create_topic(name, map) do
      {201, topic}
    else
      {:error, reason} when is_binary(reason) -> {400, %{"error" => reason}}
      _ -> {400, %{"error" => "Provide a valid JSON object with 'name'"}}
    end
  end

  defp route_api("DELETE", ["api", "topics", name], _q, _b) do
    case Broker.delete_topic(name) do
      :ok -> {200, %{"deleted" => name}}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("POST", ["api", "topics", name, "hooks"], _q, body) do
    with {:ok, map} <- JSON.decode(body),
         hooks when is_list(hooks) <- Map.get(map, "hooks"),
         {:ok, topic} <- Broker.update_topic_hooks(name, hooks) do
      {200, topic}
    else
      {:error, msg} when is_binary(msg) -> {404, %{"error" => msg}}
      _ -> {400, %{"error" => "Provide a JSON object with a 'hooks' array"}}
    end
  end

  defp route_api("POST", ["api", "topics", name, "compact"], _q, _b) do
    case Broker.compact_topic(name) do
      {:ok, result} -> {200, result}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("GET", ["api", "topics", name, "messages"], q, _b) do
    opts = %{
      "from_offset" => Map.get(q, "from_offset", "0"),
      "limit" => Map.get(q, "limit", "60"),
      "q" => Map.get(q, "q", ""),
      "partition" => parse_optional_int(Map.get(q, "partition"))
    }

    case Broker.read_messages(name, opts) do
      {:ok, msgs} -> {200, %{"messages" => msgs}}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("POST", ["api", "topics", name, "messages"], _q, body) do
    with {:ok, map} <- JSON.decode(body) do
      payload = Map.get(map, "payload", map)
      opts = %{"key" => Map.get(map, "key", ""), "headers" => Map.get(map, "headers", %{})}

      case Broker.publish(name, payload, opts) do
        {:ok, msg} -> {201, msg}
        {:error, reason} -> {404, %{"error" => reason}}
      end
    else
      {:error, reason} -> {400, %{"error" => reason}}
    end
  end

  defp route_api("GET", ["api", "groups"], _q, _b) do
    {200, %{"groups" => Broker.list_groups()}}
  end

  defp route_api("POST", ["api", "groups"], _q, body) do
    with {:ok, map} <- JSON.decode(body),
         name when is_binary(name) <- Map.get(map, "name"),
         topic when is_binary(topic) <- Map.get(map, "topic"),
         {:ok, group} <- Broker.create_group(name, topic) do
      {201, group}
    else
      {:error, msg} when is_binary(msg) -> {400, %{"error" => msg}}
      _ -> {400, %{"error" => "Provide a JSON object with 'name' and 'topic'"}}
    end
  end

  defp route_api("DELETE", ["api", "groups", name], _q, _b) do
    case Broker.delete_group(name) do
      :ok -> {200, %{"deleted" => name}}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("POST", ["api", "groups", name, "reset"], _q, body) do
    pos =
      case JSON.decode(body) do
        {:ok, %{"position" => p}} -> p
        _ -> "earliest"
      end

    case Broker.reset_group(name, pos) do
      {:ok, group} -> {200, group}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("GET", ["api", "dlq"], _q, _b) do
    {200, %{"entries" => Broker.list_dlq()}}
  end

  defp route_api("POST", ["api", "dlq", id, "replay"], _q, _b) do
    case Broker.replay_dlq(id) do
      {:ok, msg} -> {200, msg}
      {:error, msg} -> {404, %{"error" => msg}}
    end
  end

  defp route_api("DELETE", ["api", "dlq"], _q, _b) do
    :ok = Broker.purge_dlq()
    {200, %{"purged" => true}}
  end

  defp route_api(_method, _segments, _q, _b) do
    {404, %{"error" => "Not found"}}
  end

  defp sse_loop(socket) do
    receive do
      {:pulsemq_event, event, data} ->
        chunk = "event: #{event}\ndata: #{JSON.encode!(data)}\n\n"

        case :gen_tcp.send(socket, chunk) do
          :ok -> sse_loop(socket)
          {:error, _} -> :ok
        end
    after
      15_000 ->
        case :gen_tcp.send(socket, ": keepalive\n\n") do
          :ok -> sse_loop(socket)
          {:error, _} -> :ok
        end
    end
  end

  defp serve_static(socket, filename, content_type) do
    path = Path.join([static_dir(), filename])

    case File.read(path) do
      {:ok, body} ->
        resp =
          "HTTP/1.1 200 OK\r\n" <>
            "Content-Type: #{content_type}\r\n" <>
            "Content-Length: #{byte_size(body)}\r\n" <>
            "Connection: close\r\n\r\n" <>
            body

        :gen_tcp.send(socket, resp)
        :gen_tcp.close(socket)

      {:error, _} ->
        send_json(socket, 404, %{"error" => "Static asset not found: #{filename}"})
    end
  end

  defp static_dir do
    case :code.priv_dir(:pulsemq) do
      dir when is_list(dir) -> Path.join(List.to_string(dir), "static")
      _ -> Path.expand("priv/static")
    end
  end

  defp send_json(socket, status, payload) do
    body = JSON.encode!(payload)
    reason = status_text(status)

    resp =
      "HTTP/1.1 #{status} #{reason}\r\n" <>
        "Content-Type: application/json; charset=utf-8\r\n" <>
        "Content-Length: #{byte_size(body)}\r\n" <>
        "Access-Control-Allow-Origin: *\r\n" <>
        "Connection: close\r\n\r\n" <>
        body

    :gen_tcp.send(socket, resp)
    :gen_tcp.close(socket)
  end

  defp status_text(200), do: "OK"
  defp status_text(201), do: "Created"
  defp status_text(400), do: "Bad Request"
  defp status_text(404), do: "Not Found"
  defp status_text(_), do: "OK"

  defp parse_optional_int(nil), do: nil
  defp parse_optional_int(""), do: nil

  defp parse_optional_int(val) do
    case Integer.parse(val) do
      {n, _} -> n
      :error -> nil
    end
  end
end
