use std::fs::{self, File};
use std::io;
use std::path::{Path, PathBuf};
use std::time::Duration;

use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Event, Pod};
use kube::api::{ListParams, WatchParams};
use kube::{Api, Client, Resource};
use serde::de::DeserializeOwned;
use thiserror::Error;
use tokio::time::{error::Elapsed, timeout};

use crate::cli::{Args, Input};
use crate::grpc::{GrpcEndpoint, GrpcError};
use crate::ingest::spool::Spool;
use crate::webhook;

const KUBERNETES_CHECK_TIMEOUT: Duration = Duration::from_secs(15);
const LIST_PAGE_SIZE: u32 = 1; // object per list probe

#[derive(Debug, Error)]
pub(crate) enum CheckError {
    #[error("invalid disk queue configuration: {0}")]
    Spool(#[source] io::Error),
    #[error("could not read export {path}: {source}")]
    Export { path: PathBuf, source: io::Error },
    #[error(transparent)]
    Webhook(#[from] webhook::WebhookError),
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    #[error("could not configure the Kubernetes client")]
    KubernetesClient(#[source] kube::Error),
    #[error("Kubernetes {operation} failed for {resource} ({status})")]
    KubernetesAccess {
        operation: &'static str,
        resource: String,
        status: String,
    },
    #[error("timed out checking Kubernetes API access")]
    KubernetesTimeout(#[from] Elapsed),
}

pub(crate) async fn run(
    args: &Args,
    input: &Input,
    endpoint: &GrpcEndpoint,
) -> Result<(), CheckError> {
    Spool::check_configuration(
        &args.spool_dir,
        endpoint.agent_id,
        input.spool_name(),
        args.spool_max_bytes,
        args.spool_max_files,
    )
    .map_err(CheckError::Spool)?;
    match input {
        Input::Tetragon(path) | Input::Hubble(path) => {
            check_export(path).map_err(|source| CheckError::Export {
                path: path.clone(),
                source,
            })?;
        }
        Input::Webhook(config) => {
            webhook::tls_config(config)?;
        }
        _ => {}
    }
    tracing::info!(
        agent_id = %endpoint.agent_id,
        input = input.spool_name(),
        "Local installation checks passed"
    );

    if args.check_network {
        endpoint.check().await?;
        tracing::info!("CargoWatch authenticated the certificate over mTLS");
        timeout(
            KUBERNETES_CHECK_TIMEOUT,
            check_kubernetes(input, args.watch_kubelet_image_events),
        )
        .await??;
        tracing::info!("Network checks passed");
    }
    Ok(())
}

fn check_export(path: &Path) -> io::Result<()> {
    // The collector scans this directory for rotated exports as well.
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    fs::read_dir(parent)?;
    if !fs::metadata(path)?.is_file() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "export must be a regular file",
        ));
    }
    File::open(path)?;
    Ok(())
}

async fn check_kubernetes(input: &Input, watch_kubelet: bool) -> Result<(), CheckError> {
    if !matches!(
        input,
        Input::WatchDeployments(_) | Input::WatchPodImages(_) | Input::WatchPodSecurity(_)
    ) {
        return Ok(());
    }
    let client = Client::try_default()
        .await
        .map_err(CheckError::KubernetesClient)?;
    match input {
        Input::WatchDeployments(namespaces) => {
            for namespace in namespaces {
                check_api(
                    &Api::<Deployment>::namespaced(client.clone(), namespace),
                    "",
                    &format!("Deployments in {namespace}"),
                )
                .await?;
            }
        }
        Input::WatchPodImages(node) | Input::WatchPodSecurity(node) => {
            check_api(
                &Api::<Pod>::all(client.clone()),
                &format!("spec.nodeName={node}"),
                "Pods",
            )
            .await?;
            if matches!(input, Input::WatchPodImages(_)) && watch_kubelet {
                check_api(
                    &Api::<Event>::all(client),
                    "involvedObject.kind=Pod,source=kubelet",
                    "kubelet Events",
                )
                .await?;
            }
        }
        _ => {}
    }
    tracing::info!("Kubernetes list and watch access verified");
    Ok(())
}

async fn check_api<K: Clone + DeserializeOwned + Resource + std::fmt::Debug>(
    api: &Api<K>,
    fields: &str,
    resource: &str,
) -> Result<(), CheckError> {
    let list = api
        .list_metadata(&ListParams::default().fields(fields).limit(LIST_PAGE_SIZE))
        .await
        .map_err(|error| access_error("list", resource, &error))?;
    let version = list.metadata.resource_version.as_deref().unwrap_or("0");
    // Await the HTTP response to check authorization without waiting for a resource change.
    let watch = api
        .watch(&WatchParams::default().fields(fields), version)
        .await
        .map_err(|error| access_error("watch", resource, &error))?;
    drop(watch);
    Ok(())
}

fn access_error(operation: &'static str, resource: &str, error: &kube::Error) -> CheckError {
    // Client errors can include endpoint or credential details.
    let status = match error {
        kube::Error::Api(response) => response.code.to_string(),
        _ => "client error".to_owned(),
    };
    CheckError::KubernetesAccess {
        operation,
        resource: resource.to_owned(),
        status,
    }
}
