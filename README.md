# CargoAgent

CargoAgent collects Kubernetes security telemetry and sends it to [CargoWatch](https://github.com/n0kk23/cargowatch) over gRPC with mutual TLS. The Helm chart runs it as a DaemonSet on Linux worker nodes. It collects Tetragon events by default and can also collect Cilium Hubble flows, container image observations and Pod security settings. The CLI also supports Kubernetes Audit ingestion and Deployment watches.

## Deploy

With Helm 3 and `kubectl` configured for the cluster, apply the [Tetragon export settings](deploy/kubernetes/tetragon-agent-values.yaml) so it writes `/var/log/tetragon/tetragon.log` on the worker nodes. Use the [chart values](deploy/kubernetes/cargowatch-agent/values.yaml) to change the path or enable other collectors. The namespace must allow the chart's host mounts and root UID.

Register the agent with an enabled cluster in CargoWatch using `PUT /v1/clusters/<cluster_id>/agents/<agent_id>`. The client certificate must have the URI SAN `urn:cargowatch:agent:<agent_id>`. Create a Secret with the CA that verifies CargoWatch, the agent certificate chain and its private key.

```sh
kubectl create namespace cargoagent
kubectl -n cargoagent create secret generic cargoagent-tls \
  --from-file=ca.crt=server-ca.pem \
  --from-file=tls.crt=agent-chain.pem \
  --from-file=tls.key=agent-key.pem

helm upgrade --install cargoagent oci://ghcr.io/n0kk23/cargowatch-agent \
  --version 0.1.0 --namespace cargoagent \
  --set-string endpoint=https://ingest.example.com:443 \
  --set-string tlsSecretName=cargoagent-tls

kubectl -n cargoagent rollout status daemonset/cargoagent
```

If your registry requires authentication, run `helm registry login ghcr.io` and pass an existing registry Secret to Helm with `--set-string 'imagePullSecrets[0].name=registry-credentials'`. The default image is `ghcr.io/n0kk23/cargoagent:0.1.0`. Set `image=ghcr.io/n0kk23/cargoagent:0.1.0-debian` for the Debian image with a shell.

The chart archive is also available in [GitHub Releases](https://github.com/n0kk23/cargoagent/releases/tag/v0.1.0).

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `CARGOWATCH_AGENT_CONNECT_TIMEOUT_SECONDS` | `5` | TCP connection timeout for gRPC. Helm can override it with `connectTimeoutSeconds`. |
| `CARGOWATCH_AGENT_REPORT_INTERVAL_SECONDS` | `300` | Interval between readiness reports. Helm can override it with `reportIntervalSeconds`. |
| `CARGOWATCH_AGENT_STATUS_INTERVAL_SECONDS` | `30` | Interval between local collector status reports. |
| `CARGOWATCH_AGENT_SPOOL_MAX_FILES` | `16384` | Maximum pending batch files per collector. |
| `CARGOWATCH_AUDIT_IMPORT_TIMEOUT_SECONDS` | `25` | Time budget for a one-shot Audit file import. |
| `CARGOWATCH_NODE_NAME` | Empty | Node name in collector reports. Helm sets it from the Pod's node. |
