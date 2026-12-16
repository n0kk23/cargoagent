# CargoAgent

CargoAgent is the Rust collector for [CargoWatch](https://github.com/n0kk23/cargowatch), a self-hosted SIEM. It runs inside monitored Kubernetes clusters and forwards security telemetry to CargoWatch for detection and investigation.

## Architecture

The [Helm chart](deploy/kubernetes/cargowatch-agent) runs node collectors as a DaemonSet with one Pod per selected Linux worker node. The collectors read Tetragon and Cilium Hubble exports and watch Kubernetes resources. Kubernetes audit ingestion and Deployment watching run as separate agent processes.

CargoAgent writes batches to a persistent local queue and sends them over gRPC with mutual TLS using the [shared Protobuf contract](proto/ingest.proto). The queue retains batches across restarts and retries them until CargoWatch acknowledges receipt.

CargoWatch uses the agent certificate to identify the source cluster. A message broker buffers accepted batches before the backend normalizes events and stores them in ClickHouse.

## Deploy with Helm

This example enables Tetragon process events. Run the commands from the repository root with Docker, Helm 3 and `kubectl` configured for the monitored cluster. The agent namespace must allow the chart's `hostPath` mounts and root UID. You'll also need a running CargoWatch instance with an enabled cluster record and a gRPC endpoint reachable from the worker nodes.

### 1. Build and publish the agent image

Use a registry the nodes can pull from. Match `--platform` to the worker architecture, or pass both platforms for a mixed cluster.

```sh
agent_image=registry.example.com/cargoagent:deploy
docker buildx build --platform linux/amd64 --tag "$agent_image" --push .
```

### 2. Register the agent and create its TLS Secret

Prepare the CA certificate that verifies the CargoWatch gRPC server (`ca.crt`), an agent client certificate chain trusted by CargoWatch (`tls.crt`) and its private key (`tls.key`). The client certificate must have a URI SAN of `urn:cargowatch:agent:<agent_id>` with a UUID as the agent ID. The DaemonSet uses this identity on all its nodes.

Using an authenticated CargoWatch session with permission to register agents, send `PUT /v1/clusters/<cluster_id>/agents/<agent_id>` to the CargoWatch REST API with an empty body. Use the enabled cluster's UUID and the UUID from the certificate. A successful request returns HTTP `204`.

```sh
kubectl create namespace cargoagent --dry-run=client -o yaml | kubectl apply -f -
kubectl -n cargoagent create secret generic cargoagent-tls \
  --from-file=ca.crt=./ca.crt \
  --from-file=tls.crt=./tls.crt \
  --from-file=tls.key=./tls.key
```

### 3. Configure the Tetragon exporter

For a new Tetragon release, install the upstream chart with the supplied values. If you already run Tetragon, apply the export settings to your existing release configuration so it writes `/var/log/tetragon/tetragon.log` on the worker nodes. [Tetragon installation guide](https://tetragon.io/docs/installation/kubernetes/)

```sh
helm repo add cilium https://helm.cilium.io
helm repo update cilium
helm upgrade --install tetragon cilium/tetragon --version 1.8.0 \
  --namespace kube-system --values deploy/kubernetes/tetragon-agent-values.yaml
kubectl -n kube-system rollout status daemonset/tetragon --timeout=5m
```

### 4. Install and verify CargoAgent

Replace the example address with your CargoWatch gRPC ingest endpoint. Tetragon is enabled by default. Use the [chart values](deploy/kubernetes/cargowatch-agent/values.yaml) to select other collectors or restrict collection to specific workers.

```sh
helm upgrade --install cargoagent ./deploy/kubernetes/cargowatch-agent \
  --namespace cargoagent \
  --set-string image="$agent_image" \
  --set-string endpoint=https://ingest.example.com:443 \
  --set-string tlsSecretName=cargoagent-tls
kubectl -n cargoagent rollout status daemonset/cargoagent --timeout=5m
kubectl -n cargoagent get pods -l app.kubernetes.io/instance=cargoagent -o wide
```

In the CargoWatch REST API, `GET /v1/clusters` should show recent `agentSources` reports for the expected nodes. After a workload generates process events, check that the Tetragon entry in `sourceProgress` shows a recent `lastProcessedBatchAt`.
