# Local FoundationDB smoke test

This is an incomplete FDB-only test, not the netphys deployment. The generated
Pods do not yet contain netphysd, and neither browser access nor scaling
transitions are verified.

The tested baseline is Docker Desktop 4.101.0, Kubernetes 1.36.1 in kind mode
with six nodes, the default `standard` storage class, operator v2.40.0 at
`4dca26e597c0f5a69e67b03dc59f28054bd513db`, and official FoundationDB 8.0.1
images. The control-plane node has a `NoSchedule` taint; the test Pod tolerates
it. The example grants the FDB monitor permission to update Pods in the test
namespace and runs its FDB containers as root. It is not a production
security configuration.

Do not scale this configuration down. The upstream operator deletes the PVC
of each removed process group. A six-to-one test was stopped before PVC
deletion; all six PVCs were retained and the cluster was restored to healthy
triple replication. Preserving and reusing those volumes requires further work.

The fork's opt-in retention code is experimental and has not passed live scale
tests. It records PVC identities in a cluster-owned ConfigMap and adds a
retention finalizer. The finalizer is persisted before registering the PVC UID;
if registration fails, the Pod remains and retries reserve the process-group
ID without offering the claim for reuse. Disabling the option does not release
protected claims.
Do not delete the registry, remove the finalizers, or return a cluster with
retained claims to the upstream operator as a rollback shortcut.

The published frontend accepts `gw`, `disc`, `cert`, `zone` and `route` query
parameters. Its current owner discovery expects per-owner HTTPS hash endpoints;
the local netphys discovery listener is plain HTTP. Browser access therefore
still requires HTTPS discovery, UDP forwarding and frontend compatibility
testing. A real browser load of the published page rendered, but its default
`https://cube-sandbox.fly.dev/owner`, `/cert-hash` and `/zone` requests failed
with `ERR_NAME_NOT_RESOLVED`; shared-state and routing behavior were not tested.

These commands run in WSL from the operator checkout. `kubectl.exe` is the
Docker Desktop executable; adjust its location for your Windows account.
Elixir with OTP 27 or later is required for the JSON generator.

```sh
K="/mnt/c/Users/ernest.lee/AppData/Local/Programs/DockerDesktop/resources/bin/kubectl.exe"
"$K" --context docker-desktop get nodes
"$K" --context docker-desktop get storageclass
"$K" --context docker-desktop get crd
```

Only install these CRDs on a cluster without existing FoundationDB CRDs.
They and the operator's ClusterRoles are cluster-wide; inspect existing
resources before applying anything to a shared cluster.

```sh
"$K" --context docker-desktop create namespace hidama-fdb-local
"$K" --context docker-desktop apply -f "$(wslpath -w "$PWD/config/crd/bases")"
"$K" --context docker-desktop apply -k "$(wslpath -w "$PWD/config/netphys/local-operator")"
"$K" --context docker-desktop apply -f "$(wslpath -w "$PWD/config/netphys/service-account.yaml")"
"$K" --context docker-desktop -n hidama-fdb-local rollout status deployment/fdb-kubernetes-operator-controller-manager
```

A node count is required; there is no default. Choose a count from 1 through 6
and a fresh cluster name for each smoke run. Do not change the count on an
existing cluster; scale-down can delete its PVCs.

```sh
ERL_FLAGS='+S 2:2' elixir config/netphys/topology_test.exs
COUNT=6
NAME="netphys-local-${COUNT}"
ERL_FLAGS='+S 2:2' elixir config/netphys/topology.exs "$COUNT" "$NAME" |
  "$K" --context docker-desktop create -f -
"$K" --context docker-desktop -n hidama-fdb-local get foundationdbclusters
"$K" --context docker-desktop -n hidama-fdb-local get pods -o wide
"$K" --context docker-desktop -n hidama-fdb-local get pvc
```

In the six-Pod smoke test, FoundationDB reported six processes, six zones,
five coordinators, triple redundancy and fault tolerance of two machines.
Those are virtual nodes on one physical computer, not independent hosts.
The one- and six-Pod databases both passed a write/read/clear test. The
operator recreated one deleted six-node Pod with the same PVC, and a database
value remained readable. The reported two-machine fault tolerance has not been
validated by a two-node failure test.

Keep the test PVCs unless their contents are explicitly disposable. Do not
delete shared CRDs or ClusterRoles as a shortcut for cleaning up this test.
