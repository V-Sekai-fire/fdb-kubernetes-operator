ExUnit.start()

defmodule LocalFoundationDBTopologyTest do
  use ExUnit.Case, async: false

  @script Path.join(__DIR__, "topology.exs")

  test "one count controls all six cluster sizes" do
    for {count, redundancy} <- Enum.zip(1..6, ~w(single single double double triple triple)) do
      {output, 0} = System.cmd("elixir", [@script, Integer.to_string(count)])
      cluster = :json.decode(output)
      spec = cluster["spec"]
      assert spec["processCounts"] == %{"storage" => count, "log" => -1, "stateless" => -1}
      assert spec["databaseConfiguration"]["redundancy_mode"] == redundancy
      assert spec["storageServersPerPod"] == 1
      assert cluster["metadata"]["namespace"] == "hidama-fdb-local"

      pod = spec["processes"]["general"]["podTemplate"]["spec"]
      assert Enum.map(pod["containers"], & &1["name"]) == [
               "foundationdb",
               "foundationdb-kubernetes-sidecar"
             ]

      [constraint] =
        pod["affinity"]["podAntiAffinity"]["requiredDuringSchedulingIgnoredDuringExecution"]

      assert constraint["topologyKey"] == "kubernetes.io/hostname"

      assert constraint["labelSelector"]["matchLabels"]["foundationdb.org/fdb-cluster-name"] ==
               cluster["metadata"]["name"]

      assert pod["serviceAccountName"] == "fdb-kubernetes"
    end
  end

  test "rejects a missing count and invalid inputs" do
    for arguments <- [[], ["0"], ["7"], ["1x"], ["1", "BAD"], ["1", "a", "b"]] do
      {_output, status} = System.cmd("elixir", [@script | arguments], stderr_to_stdout: true)
      assert status == 2
    end
  end

  test "uses the chosen cluster name for anti-affinity" do
    {output, 0} = System.cmd("elixir", [@script, "6", "netphys-six"])
    cluster = :json.decode(output)

    [constraint] =
      cluster["spec"]["processes"]["general"]["podTemplate"]["spec"]["affinity"][
        "podAntiAffinity"
      ][
        "requiredDuringSchedulingIgnoredDuringExecution"
      ]

    assert cluster["metadata"]["name"] == "netphys-six"

    assert constraint["labelSelector"]["matchLabels"]["foundationdb.org/fdb-cluster-name"] ==
             "netphys-six"
  end
end
