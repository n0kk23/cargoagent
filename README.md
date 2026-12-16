# CargoAgent

CargoAgent is a Rust agent that collects security telemetry from Kubernetes clusters and sends it to the [CargoWatch SIEM core](https://github.com/n0kk23/cargowatch). CargoWatch normalizes and stores the events, runs detections, and makes the results available for investigation.

## What it collects

- Process execution and exit events from Tetragon
- Network flow events from Cilium Hubble
- Kubernetes audit events via webhook or file import
- Deployment environment variable and reference changes, with literal values omitted
- Container image usage from Pod status and image pull events from the kubelet
- Pod security settings such as privileged containers, host namespace sharing, and hostPath mounts

CargoAgent queues event batches on disk before sending them over gRPC with mutual TLS. It retries queued batches after interruptions and removes them from disk when CargoWatch acknowledges receipt.

## Deployment

The [Helm chart](deploy/kubernetes/cargowatch-agent) deploys the node collectors as a DaemonSet on selected Linux worker nodes. Audit ingestion and Deployment watching run as separate agent modes.

To configure the chart, provide an agent image, the CargoWatch gRPC endpoint, and an existing Kubernetes Secret containing `ca.crt`, `tls.crt`, and `tls.key`. Register the agent certificate's UUID with CargoWatch before deploying. Collector settings are documented in [values.yaml](deploy/kubernetes/cargowatch-agent/values.yaml).

The [Dockerfile](Dockerfile) builds a Distroless image by default and provides a `debian` target with a shell for diagnostics.

The spool limits pending batches per input mode by bytes and file count. Set `--spool-max-files` or `CARGOWATCH_AGENT_SPOOL_MAX_FILES` to override the default of 16,384 pending files. On Unix, the spool root must be owned by the agent's effective user and writable only by that user. Its per-agent and per-mode directories must also deny other users access. Use a spool root under trusted parent directories.

Replay moves a corrupt batch to a quarantine file in the same directory and continues with the next batch. The queue uses 16 quarantine slots per mode and replaces an earlier sample when a slot is reused. Each move logs the batch ID, file path and process counter `spool_quarantined_batches_total`.

### Kubernetes Audit webhook

Start a separate agent process with outbound gRPC credentials and inbound webhook credentials.

```sh
cargowatch-agent \
  --endpoint=https://ingest.example.com:443 \
  --ca=/etc/cargoagent/ingest/ca.pem \
  --cert=/etc/cargoagent/ingest/agent-chain.pem \
  --key=/etc/cargoagent/ingest/agent-key.pem \
  --listen=0.0.0.0:8443 \
  --webhook-client-ca=/etc/cargoagent/audit/client-ca.pem \
  --webhook-cert=/etc/cargoagent/audit/server-chain.pem \
  --webhook-key=/etc/cargoagent/audit/server-key.pem
```

The webhook requires a client certificate. Use a dedicated client CA that issues certificates for the kube-apiserver audit senders. The agent trusts every valid client certificate chained to a CA in `--webhook-client-ca`. The webhook server certificate must cover the DNS name used in the webhook URL.

Set `--audit-webhook-config-file=/etc/kubernetes/audit/webhook.kubeconfig` on kube-apiserver. Mount the kubeconfig and its referenced PEM files where kube-apiserver can read them. The server CA in this kubeconfig verifies the agent. The client certificate and key authenticate kube-apiserver to the agent. [Kubernetes Audit documentation](https://kubernetes.io/docs/tasks/debug/debug-cluster/audit/#webhook-backend)

```yaml
apiVersion: v1
kind: Config
clusters:
  - name: cargoagent
    cluster:
      server: https://audit.example.com:8443/v1/ingest/kubernetes-audit
      certificate-authority: /etc/kubernetes/audit/server-ca.pem
users:
  - name: kube-apiserver
    user:
      client-certificate: /etc/kubernetes/audit/client-chain.pem
      client-key: /etc/kubernetes/audit/client-key.pem
contexts:
  - name: audit
    context:
      cluster: cargoagent
      user: kube-apiserver
current-context: audit
```
