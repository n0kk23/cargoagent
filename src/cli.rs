use std::fs::File;
use std::io::{self, Read};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::LazyLock;

use clap::Parser;
use regex::Regex;
use thiserror::Error;
use uuid::Uuid;

use crate::ingest::audit::AuditBatch;
use crate::ingest::batch::{BatchError, MAX_PAYLOAD_BYTES, Source};
use crate::ingest::spool::DEFAULT_MAX_FILES;
use crate::webhook::WebhookConfig;

const DEFAULT_REPORT_INTERVAL_SECONDS: i32 = 300;
const DEFAULT_STATUS_INTERVAL_SECONDS: u64 = 30;
const MIN_REPORT_INTERVAL_SECONDS: i64 = 1;
const DEFAULT_IMPORT_TIMEOUT_SECONDS: u64 = 25;
const DEFAULT_CONNECT_TIMEOUT_SECONDS: u64 = 5;

#[derive(Parser)]
#[command(
    about = "Collect and deliver Kubernetes events to CargoWatch",
    version = concat!("v", env!("CARGO_PKG_VERSION"))
)]
pub(crate) struct Args {
    /// Check the selected input and local configuration, then exit
    #[arg(long, requires = "expected_agent_id")]
    pub(crate) check: bool,

    /// Also check ingest mTLS and Kubernetes API access, where applicable
    #[arg(long, requires = "check")]
    pub(crate) check_network: bool,

    /// Agent UUID from its server registration
    #[arg(long, requires = "check")]
    pub(crate) expected_agent_id: Option<Uuid>,

    /// HTTPS address of the gRPC ingest service
    #[arg(long)]
    pub(crate) endpoint: String,

    /// Maximum seconds to open the TCP connection for gRPC
    #[arg(
        long,
        env = "CARGOWATCH_AGENT_CONNECT_TIMEOUT_SECONDS",
        default_value_t = DEFAULT_CONNECT_TIMEOUT_SECONDS,
        value_parser = clap::value_parser!(u64).range(1..)
    )]
    pub(crate) connect_timeout_seconds: u64,

    /// CA certificate used to verify the ingest server
    #[arg(long)]
    pub(crate) ca: PathBuf,

    /// Agent certificate chain in PEM format
    #[arg(long)]
    pub(crate) cert: PathBuf,

    /// Agent private key in PEM format
    #[arg(long)]
    pub(crate) key: PathBuf,

    /// Durable queue root on persistent local storage
    #[arg(
        long,
        value_name = "DIR",
        default_value = "/var/lib/cargowatch-agent/spool"
    )]
    pub(crate) spool_dir: PathBuf,

    /// Maximum bytes on disk per input mode
    #[arg(long, default_value_t = 512 * 1024 * 1024)]
    pub(crate) spool_max_bytes: u64,

    /// Maximum pending batch files per input mode
    #[arg(long, env = "CARGOWATCH_AGENT_SPOOL_MAX_FILES", default_value_t = DEFAULT_MAX_FILES)]
    pub(crate) spool_max_files: usize,

    /// Seconds between collector readiness reports
    #[arg(long, env = "CARGOWATCH_AGENT_REPORT_INTERVAL_SECONDS", default_value_t = DEFAULT_REPORT_INTERVAL_SECONDS, value_parser = clap::value_parser!(i32).range(MIN_REPORT_INTERVAL_SECONDS..))]
    pub(crate) report_interval_seconds: i32,

    /// Seconds between local collector status reports
    #[arg(long, env = "CARGOWATCH_AGENT_STATUS_INTERVAL_SECONDS", default_value_t = DEFAULT_STATUS_INTERVAL_SECONDS, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) status_interval_seconds: u64,

    /// Time budget in seconds for a one-shot Audit import, including replay.
    #[arg(long, env = "CARGOWATCH_AUDIT_IMPORT_TIMEOUT_SECONDS", default_value_t = DEFAULT_IMPORT_TIMEOUT_SECONDS, value_parser = clap::value_parser!(u64).range(1..))]
    pub(crate) import_timeout_seconds: u64,

    /// Kubernetes Audit v1 `EventList` file
    #[arg(long, required_unless_present_any = ["listen", "watch_deployments", "tetragon_export", "hubble_export", "watch_pod_images", "watch_pod_security"], conflicts_with_all = ["listen", "watch_deployments", "tetragon_export", "hubble_export", "watch_pod_images", "watch_pod_security"])]
    payload: Option<PathBuf>,

    /// UUID to reuse when resending the same payload
    #[arg(long, required_unless_present_any = ["listen", "watch_deployments", "tetragon_export", "hubble_export", "watch_pod_images", "watch_pod_security"], conflicts_with_all = ["listen", "watch_deployments", "tetragon_export", "hubble_export", "watch_pod_images", "watch_pod_security"])]
    batch_id: Option<Uuid>,

    /// Listen address of the Kubernetes Audit mTLS webhook
    #[arg(long, requires_all = ["webhook_client_ca", "webhook_cert", "webhook_key"])]
    listen: Option<SocketAddr>,

    /// PEM CA bundle used to authenticate kube-apiserver
    #[arg(long, requires = "listen")]
    webhook_client_ca: Option<PathBuf>,

    /// Audit webhook server certificate chain in PEM format
    #[arg(long, requires = "listen")]
    webhook_cert: Option<PathBuf>,

    /// Audit webhook server private key in PEM format
    #[arg(long, requires = "listen")]
    webhook_key: Option<PathBuf>,

    /// Watch Deployments in this namespace using kubeconfig or in-cluster credentials. Repeat to add namespaces.
    #[arg(long, value_name = "NAMESPACE", conflicts_with = "listen", value_parser = parse_namespace)]
    watch_deployments: Vec<String>,

    /// Follow the node's Tetragon JSON export file from the beginning.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["listen", "watch_deployments"])]
    tetragon_export: Option<PathBuf>,

    /// Follow the node's Cilium Hubble JSON export file.
    #[arg(long, value_name = "PATH", conflicts_with_all = ["listen", "watch_deployments", "tetragon_export"])]
    hubble_export: Option<PathBuf>,

    /// Watch container image usage in Pod statuses for this node.
    #[arg(long, value_name = "NODE", value_parser = parse_node, conflicts_with_all = ["listen", "watch_deployments", "tetragon_export", "hubble_export"])]
    watch_pod_images: Option<String>,

    /// Also observe image pulls, failures and cache hits reported by the kubelet.
    #[arg(long, requires = "watch_pod_images")]
    pub(crate) watch_kubelet_image_events: bool,

    /// Watch security-relevant settings of Pods assigned to this node.
    #[arg(long, value_name = "NODE", value_parser = parse_node, conflicts_with_all = ["listen", "watch_deployments", "tetragon_export", "hubble_export", "watch_pod_images"])]
    watch_pod_security: Option<String>,
}

pub(crate) enum Input {
    File(AuditBatch),
    Webhook(WebhookConfig),
    WatchDeployments(Vec<String>),
    Tetragon(PathBuf),
    Hubble(PathBuf),
    WatchPodImages(String),
    WatchPodSecurity(String),
}

impl Input {
    pub(crate) fn collector_source(&self) -> Option<Source> {
        match self {
            Self::File(_) => None,
            Self::Webhook(_) => Some(Source::KubernetesAudit),
            Self::WatchDeployments(_) => Some(Source::DeploymentChange),
            Self::Tetragon(_) => Some(Source::Tetragon),
            Self::Hubble(_) => Some(Source::Hubble),
            Self::WatchPodImages(_) => Some(Source::ImageObservation),
            Self::WatchPodSecurity(_) => Some(Source::PodSecurity),
        }
    }

    pub(crate) fn spool_name(&self) -> &'static str {
        match self {
            Self::File(_) => "audit-file",
            Self::Webhook(_) => "audit-webhook",
            Self::WatchDeployments(_) => "deployment",
            Self::Tetragon(_) => "tetragon",
            Self::Hubble(_) => "hubble",
            Self::WatchPodImages(_) => "image",
            Self::WatchPodSecurity(_) => "pod-security",
        }
    }
}

#[derive(Debug, Error)]
pub(crate) enum InputError {
    #[error("could not read the Audit EventList file")]
    AuditFile(#[from] io::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error("payload path and batch ID are required for file delivery")]
    MissingFileArguments,
    #[error("client CA, server certificate, and server key are required for the Audit webhook")]
    MissingWebhookTlsArguments,
}

impl Args {
    pub(crate) fn input(&mut self) -> Result<Input, InputError> {
        if let Some(path) = self.tetragon_export.take() {
            return Ok(Input::Tetragon(path));
        }
        if let Some(path) = self.hubble_export.take() {
            return Ok(Input::Hubble(path));
        }
        if let Some(node) = self.watch_pod_images.take() {
            return Ok(Input::WatchPodImages(node));
        }
        if let Some(node) = self.watch_pod_security.take() {
            return Ok(Input::WatchPodSecurity(node));
        }
        if let Some(address) = self.listen {
            let (Some(client_ca), Some(cert), Some(key)) = (
                self.webhook_client_ca.take(),
                self.webhook_cert.take(),
                self.webhook_key.take(),
            ) else {
                return Err(InputError::MissingWebhookTlsArguments);
            };
            return Ok(Input::Webhook(WebhookConfig {
                address,
                client_ca,
                cert,
                key,
            }));
        }
        if !self.watch_deployments.is_empty() {
            let mut namespaces = std::mem::take(&mut self.watch_deployments);
            namespaces.sort();
            namespaces.dedup();
            return Ok(Input::WatchDeployments(namespaces));
        }
        let (Some(path), Some(id)) = (&self.payload, self.batch_id) else {
            return Err(InputError::MissingFileArguments);
        };
        let mut payload = Vec::new();
        File::open(path)?
            .take(MAX_PAYLOAD_BYTES as u64 + 1)
            .read_to_end(&mut payload)?;
        Ok(Input::File(AuditBatch::new(id, payload)?))
    }
}

fn parse_namespace(input: &str) -> Result<String, &'static str> {
    #[expect(
        clippy::expect_used,
        reason = "the fixed DNS-label pattern is valid and compiled independently of CLI input"
    )]
    static DNS_LABEL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
            .expect("the Kubernetes DNS label pattern must compile")
    });

    if input.len() > 63 || !DNS_LABEL.is_match(input) {
        return Err("expected a Kubernetes namespace name");
    }
    Ok(input.to_owned())
}

fn parse_node(input: &str) -> Result<String, &'static str> {
    const MAX_NODE_NAME_BYTES: usize = 253;
    #[expect(
        clippy::expect_used,
        reason = "the fixed DNS subdomain pattern is valid and compiled independently of CLI input"
    )]
    static DNS_SUBDOMAIN: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?(\.[a-z0-9]([-a-z0-9]*[a-z0-9])?)*$")
            .expect("the Kubernetes DNS subdomain pattern must compile")
    });

    // The Kubernetes API applies the length limit to the whole node name.
    if input.len() > MAX_NODE_NAME_BYTES || !DNS_SUBDOMAIN.is_match(input) {
        return Err("expected a Kubernetes node name");
    }
    Ok(input.to_owned())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ingest::spool::MAX_FILE_BYTES;

    #[test]
    fn test_helm_schema_minimums_match_agent_limits() -> Result<(), serde_json::Error> {
        let schema: serde_json::Value = serde_json::from_str(include_str!(
            "../deploy/kubernetes/cargowatch-agent/values.schema.json"
        ))?;
        assert_eq!(
            schema["properties"]["spoolMaxBytes"]["minimum"],
            serde_json::json!(MAX_FILE_BYTES)
        );
        assert_eq!(
            schema["properties"]["reportIntervalSeconds"]["minimum"],
            serde_json::json!(MIN_REPORT_INTERVAL_SECONDS)
        );
        Ok(())
    }
}
