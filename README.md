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
