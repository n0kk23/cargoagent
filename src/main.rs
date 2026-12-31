mod check;
mod cli;
mod deployment;
mod grpc;
mod hubble;
mod image;
mod ingest;
mod kubernetes_watch;
mod pod_security;
mod readiness;
mod secret;
mod tetragon;
mod webhook;

use std::io;
use std::path::Path;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use thiserror::Error;
use tokio::signal;
use tokio::sync::Notify;
use tokio::task::JoinSet;

use cli::{Args, Input, InputError};
use grpc::{GrpcEndpoint, GrpcError};
use ingest::delivery::{DeliveryError, DeliveryQueue};
use ingest::spool::Spool;

#[derive(Debug, Error)]
enum RunError {
    #[error(transparent)]
    Check(#[from] check::CheckError),
    #[error(transparent)]
    Input(#[from] InputError),
    #[error(transparent)]
    Grpc(#[from] GrpcError),
    #[error(transparent)]
    Delivery(#[from] DeliveryError<GrpcError>),
    #[error("could not open the disk queue: {0}")]
    Spool(#[source] io::Error),
    #[error("timed out delivering the audit import")]
    ImportTimeout(#[from] tokio::time::error::Elapsed),
    #[error("the queued audit batch could not be found")]
    MissingBatch,
    #[error(transparent)]
    Webhook(#[from] webhook::WebhookError),
    #[error(transparent)]
    Deployment(#[from] deployment::WatchError),
    #[error(transparent)]
    Image(#[from] image::WatchError),
    #[error(transparent)]
    PodSecurity(#[from] pod_security::WatchError),
    #[error(transparent)]
    Export(#[from] ingest::export::CollectError),
    #[error("could not listen for shutdown signals")]
    Signal(#[source] io::Error),
}

#[tokio::main]
async fn main() -> ExitCode {
    let args = Args::parse();
    tracing_subscriber::fmt()
        .with_writer(io::stderr)
        .with_target(false)
        .init();

    match start(args).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(error = %error, "CargoWatch agent failed");
            ExitCode::FAILURE
        }
    }
}

async fn start(mut args: Args) -> Result<(), RunError> {
    let input = args.input()?;
    let endpoint = GrpcEndpoint::from_pem_files(
        args.endpoint.clone(),
        &args.ca,
        &args.cert,
        &args.key,
        Duration::from_secs(args.connect_timeout_seconds),
        args.expected_agent_id,
    )?;
    if args.check {
        check::run(&args, &input, &endpoint).await?;
        return Ok(());
    }
    if matches!(input, Input::File(_) | Input::Webhook(_)) {
        return run(args, input, endpoint).await;
    }

    // Tokio waits for already started blocking writes when main exits.
    tokio::select! {
        biased;
        signal = shutdown_signal() => {
            signal.map_err(RunError::Signal)?;
            tracing::info!("Stopping collector after shutdown signal");
            Ok(())
        }
        result = run(args, input, endpoint) => result,
    }
}

async fn shutdown_signal() -> io::Result<()> {
    #[cfg(unix)]
    {
        let mut terminate = signal::unix::signal(signal::unix::SignalKind::terminate())?;
        tokio::select! {
            _ = terminate.recv() => Ok(()),
            result = signal::ctrl_c() => result,
        }
    }
    #[cfg(not(unix))]
    signal::ctrl_c().await
}

async fn run(args: Args, input: Input, endpoint: GrpcEndpoint) -> Result<(), RunError> {
    let spool = Spool::open(
        args.spool_dir,
        Path::new(&endpoint.agent_id.to_string()).join(input.spool_name()),
        args.spool_max_bytes,
        args.spool_max_files,
        args.endpoint,
    )
    .await
    .map_err(RunError::Spool)?;
    let publisher = endpoint.publisher();
    let source = input.collector_source();
    let queue = Arc::new(DeliveryQueue::new(publisher.clone(), spool));
    if let Input::File(batch) = input {
        let timeout = Duration::from_secs(args.import_timeout_seconds);
        let receipt = tokio::time::timeout(timeout, queue.import(batch.into()))
            .await??
            .ok_or(RunError::MissingBatch)?;
        tracing::info!(batch_id = %receipt.batch_id, duplicate = receipt.duplicate, "Audit batch accepted");
        return Ok(());
    }

    let node_name = match &input {
        Input::WatchPodImages(node) | Input::WatchPodSecurity(node) => node.clone(),
        _ => std::env::var("CARGOWATCH_NODE_NAME").unwrap_or_default(),
    };
    let watch_count = match &input {
        Input::WatchDeployments(namespaces) => namespaces.len(),
        Input::WatchPodImages(_) if args.watch_kubelet_image_events => 2,
        Input::WatchPodImages(_) | Input::WatchPodSecurity(_) => 1,
        _ => 0,
    };
    let (sources, source_readiness) = readiness::channel(watch_count.max(1));
    // Export and webhook collectors signal startup once. Kubernetes watches
    // independently update their readiness as their connections change.
    let ready = Arc::new(Notify::new());
    let mut background = JoinSet::new();
    if let Some(source) = source {
        let ready = Arc::clone(&ready);
        let queue = Arc::clone(&queue);
        let startup = sources[0].clone();
        background.spawn(async move {
            if watch_count == 0 {
                ready.notified().await;
                startup.set(true);
            }
            publisher
                .report_ready(
                    source,
                    node_name,
                    args.report_interval_seconds,
                    &queue,
                    source_readiness,
                )
                .await;
        });
    }
    let replay_queue = Arc::clone(&queue);
    background.spawn(async move { replay_queue.replay_forever().await });
    let status_queue = Arc::clone(&queue);
    let source_name = input.spool_name();
    let export_path = match &input {
        Input::Tetragon(path) | Input::Hubble(path) => Some(path.clone()),
        _ => None,
    };
    let status_interval = Duration::from_secs(args.status_interval_seconds);
    background.spawn(async move {
        status_queue
            .report_forever(source_name, export_path.as_deref(), status_interval)
            .await;
    });
    match input {
        Input::File(_) => Ok(()),
        Input::Webhook(config) => webhook::serve(&config, queue, &ready)
            .await
            .map_err(RunError::from),
        Input::WatchDeployments(namespaces) => deployment::watch(namespaces, &queue, &sources)
            .await
            .map_err(RunError::from),
        Input::Hubble(path) => hubble::collect(&path, &queue, &ready, status_interval)
            .await
            .map_err(RunError::from),
        Input::WatchPodImages(node) => image::watch(&node, &queue, &sources)
            .await
            .map_err(RunError::from),
        Input::WatchPodSecurity(node) => pod_security::watch(&node, &queue, &sources[0])
            .await
            .map_err(RunError::from),
        Input::Tetragon(path) => tetragon::collect(&path, &queue, &ready, status_interval)
            .await
            .map_err(RunError::from),
    }
}
