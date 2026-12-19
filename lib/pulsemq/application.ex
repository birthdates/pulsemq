defmodule PulseMQ.Application do
  @moduledoc false

  use Application

  @impl true
  def start(_type, _args) do
    port = String.to_integer(System.get_env("PORT", "4040"))
    data_dir = System.get_env("PULSEMQ_DATA_DIR", Path.expand("data"))
    start_server? = System.get_env("PULSEMQ_NO_SERVER") != "1" and mix_env_safe() != :test
    start_demo? = System.get_env("PULSEMQ_DEMO", "1") == "1" and mix_env_safe() != :test

    children =
      [
        {PulseMQ.Broker, data_dir: data_dir, persist: mix_env_safe() != :test}
      ] ++
        if(start_demo?, do: [PulseMQ.Demo], else: []) ++
        if(start_server?, do: [{PulseMQ.Server, port: port}], else: [])

    opts = [strategy: :one_for_one, name: PulseMQ.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp mix_env_safe do
    if function_exported?(Mix, :env, 0), do: Mix.env(), else: :prod
  end
end
