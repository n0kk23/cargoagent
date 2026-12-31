mod kubelet;
mod pod;

use std::collections::HashMap;

use futures::StreamExt;
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::watcher;
use kube::{Api, Client};
use thiserror::Error;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, Source};
use crate::ingest::delivery::{DeliveryQueue, Publisher, SendError};
use crate::kubernetes_watch;
use crate::readiness::SourceReadiness;

const IMAGE_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0xe915_a207_380b_4d18_b922_ac4c_b6ff_ad2c);

#[derive(Debug, Error)]
pub(crate) enum WatchError {
    #[error("could not configure the Kubernetes client")]
    Client(#[from] kube::Error),
    #[error("the Pod image watch ended")]
    PodWatchEnded,
    #[error("the kubelet image event watch ended")]
    KubeletWatchEnded,
    #[error("could not serialize image observations")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error(transparent)]
    Queue(#[from] SendError<std::convert::Infallible>),
}

pub(crate) async fn watch<P: Publisher>(
    node: &str,
    queue: &DeliveryQueue<P>,
    sources: &[SourceReadiness],
) -> Result<(), WatchError> {
    let client = Client::try_default().await?;
    let Some(events_ready) = sources.get(1) else {
        // The entry point always allocates a readiness slot for the Pod watch.
        return watch_pods(client, node, queue, &sources[0]).await;
    };
    tokio::try_join!(
        watch_pods(client.clone(), node, queue, &sources[0]),
        Box::pin(kubelet::watch(client, node, queue, events_ready)),
    )?;
    Ok(())
}

async fn watch_pods<P: Publisher>(
    client: Client,
    node: &str,
    queue: &DeliveryQueue<P>,
    ready: &SourceReadiness,
) -> Result<(), WatchError> {
    let config = watcher::Config::default().fields(&format!("spec.nodeName={node}"));
    let stream = kubernetes_watch::watch(client, Api::<Pod>::all, config, ready);
    let mut stream = std::pin::pin!(stream);
    let mut snapshots = HashMap::new();

    while let Some(event) = stream.next().await {
        match event {
            Ok(watcher::Event::Init) => snapshots.clear(),
            Ok(watcher::Event::InitDone) => {
                tracing::info!(node, "Pod image watch synchronized");
            }
            Ok(watcher::Event::InitApply(pod) | watcher::Event::Apply(pod)) => {
                let Some(uid) = pod.metadata.uid.clone() else {
                    continue;
                };
                let Some(snapshot) = pod::Snapshot::from_pod(pod) else {
                    continue;
                };
                let payload = serde_json::to_vec(&snapshot)?;
                let id = Uuid::new_v5(&IMAGE_BATCH_NAMESPACE, &payload);
                if snapshots.get(&uid) == Some(&id) {
                    continue;
                }
                let batch = match Batch::new(Source::ImageObservation, id, payload) {
                    Ok(batch) => batch,
                    Err(BatchError::PayloadTooLarge) => {
                        tracing::warn!(
                            pod_uid = uid,
                            "Pod image observations exceed the ingest limit"
                        );
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                queue.write(batch, None).await?;
                snapshots.insert(uid, id);
            }
            Ok(watcher::Event::Delete(pod)) => {
                if let Some(uid) = pod.metadata.uid {
                    snapshots.remove(&uid);
                }
            }
            Err(_) => {
                tracing::warn!(node, "Pod image watch interrupted");
            }
        }
    }
    Err(WatchError::PodWatchEnded)
}
