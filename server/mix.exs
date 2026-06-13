defmodule Server.MixProject do
  use Mix.Project

  def project do
    [
      app: :server,
      version: "0.1.0",
      elixir: "~> 1.19",
      start_permanent: Mix.env() == :prod,
      deps: deps(),
      aliases: aliases()
    ]
  end

  # Run "mix help compile.app" to learn about applications.
  def application do
    [
      extra_applications: [:logger, :mnesia],
      mod: {Server.Application, []}
    ]
  end

  # Run "mix help deps" to learn about dependencies.
  defp deps do
    [
      {:grpc, "~> 0.11.5"},
      {:horde, "~> 0.10"},
      {:libcluster, "~> 3.5"},
      {:protobuf, "~> 0.17"}
    ]
  end

  defp aliases do
    [
      gen_proto: [
        "cmd protoc --elixir_out=plugins=grpc:./lib -I../proto monitor.proto"
      ]
    ]
  end
end
