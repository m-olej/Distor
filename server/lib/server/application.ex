defmodule Server.Application do
  @moduledoc false

  use Application

  @socket_path "/tmp/distor.sock"

  @impl true
  def start(_type, _args) do
    cleanup_socket()
    Server.TokenStore.setup()

    topologies = Application.get_env(:libcluster, :topologies, [])

    children = [
      {Cluster.Supervisor, [topologies, [name: Server.ClusterSupervisor]]},
      {Horde.Registry, name: Server.MonitorRegistry, keys: :unique, members: :auto},
      {Horde.DynamicSupervisor,
       name: Server.MonitorSupervisor, strategy: :one_for_one, members: :auto},
      {GRPC.Server.Supervisor,
       endpoint: Server.Endpoint,
       port: 0,
       start_server: true,
       adapter_opts: [ip: {:local, @socket_path}]}
    ]

    opts = [strategy: :one_for_one, name: Server.Supervisor]
    Supervisor.start_link(children, opts)
  end

  defp cleanup_socket do
    File.rm(@socket_path)
  end
end
