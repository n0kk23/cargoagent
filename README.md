# CargoAgent

CargoAgent is the Rust collector for [CargoWatch](https://github.com/n0kk23/cargowatch), a self-hosted SIEM. It runs inside monitored Kubernetes clusters and forwards security telemetry to CargoWatch for detection and investigation.

## Architecture

The [Helm chart](deploy/kubernetes/cargowatch-agent) runs node collectors as a DaemonSet with one Pod per selected Linux worker node. The collectors read Tetragon and Cilium Hubble exports and watch Kubernetes resources. Kubernetes audit ingestion and Deployment watching run as separate agent processes.

CargoAgent writes batches to a persistent local queue and sends them over gRPC with mutual TLS using the [shared Protobuf contract](proto/ingest.proto). The queue retains batches across restarts and retries them until CargoWatch acknowledges receipt.

CargoWatch uses the agent certificate to identify the source cluster. A message broker buffers accepted batches before the backend normalizes events and stores them in ClickHouse.

## Deploy with Helm

This example enables Tetragon process events. Run the commands from the repository root with Helm 3 and `kubectl` configured for the monitored cluster. The agent namespace must allow the chart's `hostPath` mounts and root UID. Provide a running CargoWatch instance with an enabled cluster record and a gRPC endpoint reachable from the worker nodes. The same image can run in different installations because the chart supplies the endpoint and mounts the operator's TLS Secret at runtime.

### 1. Choose an agent image

Set `agent_image` to a published image in a registry the workers can reach.

```sh
agent_image=registry.example.com/cargoagent:1.2.3
```

If you build and publish the image yourself, use Docker and match `--platform` to the worker architecture, or pass both platforms for a mixed cluster.

```sh
docker buildx build --platform linux/amd64 --tag "$agent_image" --push .
```

### 2. Register the agent and supply its TLS Secret

Prepare the CA certificate that verifies the CargoWatch gRPC server (`ca.crt`), an agent client certificate chain trusted by CargoWatch (`tls.crt`) and its private key (`tls.key`). The client certificate must have a URI SAN of `urn:cargowatch:agent:<agent_id>` with a UUID as the agent ID. The DaemonSet uses this identity on all its nodes.

Using an authenticated CargoWatch session with permission to register agents, send `PUT /v1/clusters/<cluster_id>/agents/<agent_id>` to the CargoWatch REST API with an empty body. Use the enabled cluster's UUID and the UUID from the certificate. A successful request returns HTTP `204`.

Use an existing Secret in the release namespace with the three keys above, or create it from your PEM files. Use your Secret's name as `tlsSecretName` in the Helm command.

```sh
kubectl create namespace cargoagent --dry-run=client -o yaml | kubectl apply -f -
kubectl -n cargoagent create secret generic cargoagent-tls \
  --from-file=ca.crt=/path/to/server-ca.pem \
  --from-file=tls.crt=/path/to/agent-chain.pem \
  --from-file=tls.key=/path/to/agent-key.pem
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

If your registry requires credentials, reference an existing registry Secret in the release namespace with `--set-string 'imagePullSecrets[0].name=registry-credentials'`.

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

CargoAgent allows 5 seconds by default to open the TCP connection for gRPC. Set `connectTimeoutSeconds` in Helm, or use `--connect-timeout-seconds` or `CARGOWATCH_AGENT_CONNECT_TIMEOUT_SECONDS` when running the binary directly. The connection timeout lets the agent retry if a replica disappears before the connection completes. Individual RPC attempts have a separate 15-second deadline, and the agent retains batches in its spool until it receives a receipt.

### Kubernetes API permissions

Enabling `imageObservations.enabled` or `podSecurity.enabled` creates a ServiceAccount and grants it cluster-wide `list` and `watch` on Pods. Enabling `imageObservations.kubeletEvents` alongside image observations adds the same permissions for core Kubernetes Events. The file-based collectors run without a Kubernetes API token. The chart mounts the ServiceAccount token only in the enabled Kubernetes watch containers.

Pod watches request Pods assigned to the agent's node through the `spec.nodeName` field selector. The kubelet Events watch requests Pod events from kubelet across the cluster and filters by node inside CargoAgent. Both filters control which data the collector uses. A token with these RBAC permissions can still list and watch the permitted resources across namespaces. Kubernetes RBAC cannot enforce a node field selector. Namespace-scoped access would require changing the collector to watch specific namespaces instead of making cluster-wide requests.

### Size the node spool and collector resources

Set `spoolMaxBytes` to an integer number of bytes to override the default of 512 MiB of queued batches per collector. For example, `--set spoolMaxBytes=268435456` allows 256 MiB per collector. Multiply by the number of enabled collectors to budget pending batches on each node. Allow extra space for quarantined batches and filesystem overhead.

For a small pilot, start with the resources below. The chart applies them to each enabled collector container. The starting values are based on a four-collector Minikube run with 12,000 HTTP requests, 48 short-lived Pods, and a brief ingest pause. Measure again under your cluster's Pod churn and export rates.

```yaml
resources:
  requests:
    cpu: 50m
    memory: 16Mi
  limits:
    cpu: 250m
    memory: 32Mi
```
