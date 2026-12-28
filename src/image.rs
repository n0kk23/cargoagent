mod kubelet;
mod pod;

use std::collections::HashMap;

use futures::StreamExt;
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client};
use thiserror::Error;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, Source};
use crate::ingest::delivery::{DeliveryQueue, Publisher, SendError};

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
    watch_kubelet: bool,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
) -> Result<(), WatchError> {
    let client = Client::try_default().await?;
    if !watch_kubelet {
        return watch_pods(client, node, queue, ready).await;
    }

    let pods_ready = Notify::new();
    let events_ready = Notify::new();
    let report_ready = async {
        tokio::join!(pods_ready.notified(), events_ready.notified());
        ready.notify_one();
        Ok(())
    };
    tokio::try_join!(
        watch_pods(client.clone(), node, queue, &pods_ready),
        Box::pin(kubelet::watch(client, node, queue, &events_ready)),
        report_ready,
    )?;
    Ok(())
}

async fn watch_pods<P: Publisher>(
    client: Client,
    node: &str,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
) -> Result<(), WatchError> {
    let api = Api::<Pod>::all(client);
    let config = watcher::Config::default().fields(&format!("spec.nodeName={node}"));
    let stream = watcher(api, config).default_backoff();
    let mut stream = std::pin::pin!(stream);
    let mut snapshots = HashMap::new();
    let mut ready = Some(ready);

    while let Some(event) = stream.next().await {
        match event {
            Ok(watcher::Event::Init) => snapshots.clear(),
            Ok(watcher::Event::InitDone) => {
                if let Some(ready) = ready.take() {
                    ready.notify_one();
                }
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
