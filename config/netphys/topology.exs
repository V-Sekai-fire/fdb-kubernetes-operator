defmodule LocalFoundationDBTopology do
  def render(count, name) when count in 1..6 do
    replicas = min(3, div(count + 1, 2))
    redundancy = Enum.at(["single", "double", "triple"], replicas - 1)

    %{
      "apiVersion" => "apps.foundationdb.org/v1beta2",
      "kind" => "FoundationDBCluster",
      "metadata" => %{"name" => name, "namespace" => "hidama-fdb-local"},
      "spec" => %{
        "version" => "8.0.1",
        "databaseConfiguration" => %{"redundancy_mode" => redundancy},
        "processCounts" => %{"storage" => count, "log" => -1, "stateless" => -1},
        "storageServersPerPod" => 1,
        "processes" => %{
          "general" => %{
            "customParameters" => ["knob_disable_posix_kernel_aio=1"],
            "volumeClaimTemplate" => %{
              "spec" => %{"resources" => %{"requests" => %{"storage" => "1Gi"}}}
            },
            "podTemplate" => %{
              "spec" => %{
                "serviceAccountName" => "fdb-kubernetes",
                "tolerations" => [
                  %{
                    "key" => "node-role.kubernetes.io/control-plane",
                    "operator" => "Exists",
                    "effect" => "NoSchedule"
                  }
                ],
                "affinity" => %{
                  "podAntiAffinity" => %{
                    "requiredDuringSchedulingIgnoredDuringExecution" => [
                      %{
                        "topologyKey" => "kubernetes.io/hostname",
                        "labelSelector" => %{
                          "matchLabels" => %{"foundationdb.org/fdb-cluster-name" => name}
                        }
                      }
                    ]
                  }
                },
                "containers" => [
                  %{
                    "name" => "foundationdb",
                    "resources" => %{"requests" => %{"cpu" => "100m", "memory" => "256Mi"}},
                    "securityContext" => %{"runAsUser" => 0}
                  },
                  %{
                    "name" => "foundationdb-kubernetes-sidecar",
                    "resources" => %{"requests" => %{"cpu" => "100m", "memory" => "128Mi"}},
                    "securityContext" => %{"runAsUser" => 0}
                  }
                ]
              }
            }
          }
        }
      }
    }
  end
end

case System.argv() do
  [argument | rest] when length(rest) <= 1 ->
    name = List.first(rest) || "netphys-local"

    case {Integer.parse(argument), Regex.match?(~r/\A[a-z]([-a-z0-9]{0,40}[a-z0-9])?\z/, name)} do
      {{count, ""}, true} when count in 1..6 ->
        IO.binwrite(:json.encode(LocalFoundationDBTopology.render(count, name)))
        IO.puts("")

      _ ->
        IO.puts(
          :stderr,
          "node count must be 1 to 6 and the cluster name must be a DNS label of at most 42 characters"
        )

        System.halt(2)
    end

  _ ->
    IO.puts(:stderr, "usage: elixir topology.exs NODE_COUNT [CLUSTER_NAME]")
    System.halt(2)
end
