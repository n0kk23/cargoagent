mod pod;

use std::collections::{BTreeSet, HashMap, HashSet};

use futures::StreamExt;
use jiff::Timestamp;
use k8s_openapi::api::core::v1::Pod;
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client};
use serde::Serialize;
use thiserror::Error;
use tokio::sync::Notify;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES, Source};
use crate::ingest::delivery::{DeliveryQueue, Publisher, SendError};
use pod::Finding;

const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0xc463_2164_a841_460d_90c2_fb13_9a44_1b0c);

#[derive(Debug, Error)]
pub(crate) enum WatchError {
    #[error("could not configure the Kubernetes client")]
    Client(#[from] kube::Error),
    #[error("the Pod security watch ended")]
    Ended,
    #[error("could not serialize Pod security observations")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
    #[error(transparent)]
    Queue(#[from] SendError<std::convert::Infallible>),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation<'a> {
    node: &'a str,
    namespace: &'a str,
    pod: &'a str,
    pod_uid: &'a str,
    observed_at: Timestamp,
    initial: bool,
    added: Vec<&'a Finding>,
    removed: Vec<&'a Finding>,
}

impl<'a> Observation<'a> {
    fn compare(
        pod: &'a Pod,
        current: &'a BTreeSet<Finding>,
        previous: Option<&'a BTreeSet<Finding>>,
        observed_at: Timestamp,
    ) -> Option<Self> {
        let (added, removed) = if let Some(previous) = previous {
            (
                current.difference(previous).collect::<Vec<_>>(),
                previous.difference(current).collect::<Vec<_>>(),
            )
        } else {
            (current.iter().collect(), Vec::new())
        };
        if added.is_empty() && removed.is_empty() {
            return None;
        }

        Some(Self {
            node: pod.spec.as_ref()?.node_name.as_deref()?,
            namespace: pod.metadata.namespace.as_deref()?,
            pod: pod.metadata.name.as_deref()?,
            pod_uid: pod.metadata.uid.as_deref()?,
            observed_at,
            initial: previous.is_none(),
            added,
            removed,
        })
    }

    fn append_batches(mut self, batches: &mut Vec<Batch>) -> Result<(), WatchError> {
        let payload = serde_json::to_vec(&self)?;
        if payload.len() <= MAX_PAYLOAD_BYTES {
            let id = Uuid::new_v5(&BATCH_NAMESPACE, &payload);
            batches.push(Batch::new(Source::PodSecurity, id, payload)?);
            return Ok(());
        }
        drop(payload);

        // Bisect by finding count and measure each part as JSON to account for escaping.
        let count = self.added.len() + self.removed.len();
        if count <= 1 {
            return Err(BatchError::PayloadTooLarge.into());
        }
        let middle = count / 2;
        let added_middle = middle.min(self.added.len());
        let second = Self {
            added: self.added.split_off(added_middle),
            removed: self.removed.split_off(middle - added_middle),
            ..self
        };
        self.append_batches(batches)?;
        second.append_batches(batches)
    }
}

pub(crate) async fn watch<P: Publisher>(
    node: &str,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
) -> Result<(), WatchError> {
    let client = Client::try_default().await?;
    let api = Api::<Pod>::all(client);
    let config = watcher::Config::default().fields(&format!("spec.nodeName={node}"));
    let stream = watcher(api, config).default_backoff();
    let mut stream = std::pin::pin!(stream);
    let mut snapshots = HashMap::new();
    let mut listing = None;
    let mut ready = Some(ready);

    while let Some(event) = stream.next().await {
        match event {
            // Keep prior observations during a relist to avoid reporting every Pod again.
            Ok(watcher::Event::Init) => listing = Some(HashSet::new()),
            Ok(watcher::Event::InitDone) => {
                if let Some(listed) = listing.take() {
                    snapshots.retain(|uid, _| listed.contains(uid));
                }
                if let Some(ready) = ready.take() {
                    ready.notify_one();
                }
                tracing::info!(node, "Pod security watch synchronized");
            }
            Ok(watcher::Event::InitApply(pod) | watcher::Event::Apply(pod)) => {
                let (Some(uid), Some(spec)) = (pod.metadata.uid.as_ref(), pod.spec.as_ref()) else {
                    continue;
                };
                if spec.node_name.as_deref() != Some(node) {
                    continue;
                }
                if let Some(listed) = &mut listing {
                    listed.insert(uid.clone());
                }
                let current = pod::findings(spec);
                let previous = snapshots.get(uid);
                if let Some(observation) =
                    Observation::compare(&pod, &current, previous, Timestamp::now())
                {
                    // Prepare all parts before writing so an oversized finding leaves the
                    // previous snapshot available for comparison on the next update.
                    let mut batches = Vec::new();
                    match observation.append_batches(&mut batches) {
                        Ok(()) => {
                            for batch in batches {
                                queue.write(batch, None).await?;
                            }
                        }
                        Err(WatchError::Batch(BatchError::PayloadTooLarge)) => {
                            tracing::warn!(
                                pod_uid = uid,
                                "Pod security observation exceeds the ingest limit for a single finding"
                            );
                            continue;
                        }
                        Err(error) => return Err(error),
                    }
                }
                snapshots.insert(uid.clone(), current);
            }
            Ok(watcher::Event::Delete(pod)) => {
                if let Some(uid) = pod.metadata.uid {
                    snapshots.remove(&uid);
                }
            }
            Err(_) => tracing::warn!(node, "Pod security watch interrupted"),
        }
    }
    Err(WatchError::Ended)
}

#[cfg(test)]
mod tests {
    use super::*;
    use k8s_openapi::api::core::v1::{
        Container, EnvVar, EphemeralContainer, HostPathVolumeSource, PodSpec, SecurityContext,
        Volume,
    };
    use kube::core::ObjectMeta;

    #[test]
    fn test_splits_oversized_observation_without_losing_findings() -> Result<(), WatchError> {
        // Two individually fitting paths whose JSON escapes push the combined payload over the limit.
        const PATH_BYTES: usize = MAX_PAYLOAD_BYTES / 3;
        let current = pod::findings(&PodSpec {
            volumes: Some(
                ["first", "second"]
                    .map(|name| Volume {
                        name: name.into(),
                        host_path: Some(HostPathVolumeSource {
                            path: format!("/{}", "\"".repeat(PATH_BYTES)),
                            ..HostPathVolumeSource::default()
                        }),
                        ..Volume::default()
                    })
                    .into(),
            ),
            ..PodSpec::default()
        });
        let previous = pod::findings(&PodSpec {
            host_pid: Some(true),
            ..PodSpec::default()
        });
        let observation = Observation {
            node: "worker",
            namespace: "demo",
            pod: "workload",
            pod_uid: "pod-uid",
            observed_at: Timestamp::UNIX_EPOCH,
            initial: false,
            added: current.iter().collect(),
            removed: previous.iter().collect(),
        };
        assert!(serde_json::to_vec(&observation)?.len() > MAX_PAYLOAD_BYTES);

        let mut batches = Vec::new();
        observation.append_batches(&mut batches)?;
        let mut added = Vec::new();
        let mut removed = Vec::new();
        let mut ids = HashSet::new();
        for batch in batches {
            assert!(batch.source == Source::PodSecurity);
            assert!(batch.payload.len() <= MAX_PAYLOAD_BYTES);
            assert_eq!(batch.id, Uuid::new_v5(&BATCH_NAMESPACE, &batch.payload));
            assert!(ids.insert(batch.id));
            let part: serde_json::Value = serde_json::from_slice(&batch.payload)?;
            assert_eq!(part["podUid"], "pod-uid");
            assert_eq!(
                part["observedAt"],
                serde_json::to_value(Timestamp::UNIX_EPOCH)?
            );
            assert_eq!(part["initial"], false);
            added.extend(serde_json::from_value::<Vec<serde_json::Value>>(
                part["added"].clone(),
            )?);
            removed.extend(serde_json::from_value::<Vec<serde_json::Value>>(
                part["removed"].clone(),
            )?);
        }
        assert_eq!(serde_json::to_value(added)?, serde_json::to_value(current)?);
        assert_eq!(
            serde_json::to_value(removed)?,
            serde_json::to_value(previous)?
        );
        Ok(())
    }

    #[test]
    fn test_reports_initial_findings_and_only_changed_fields() -> Result<(), serde_json::Error> {
        let pod = Pod {
            metadata: ObjectMeta {
                name: Some("workload".into()),
                namespace: Some("demo".into()),
                uid: Some("pod-uid".into()),
                ..ObjectMeta::default()
            },
            spec: Some(PodSpec {
                node_name: Some("worker".into()),
                ..PodSpec::default()
            }),
            ..Pod::default()
        };
        let mut spec = PodSpec {
            host_network: Some(true),
            host_pid: Some(true),
            host_ipc: Some(true),
            containers: vec![Container {
                name: "app".into(),
                env: Some(vec![EnvVar {
                    name: "PRIVATE".into(),
                    value: Some("private-value".into()),
                    ..EnvVar::default()
                }]),
                security_context: Some(SecurityContext {
                    privileged: Some(true),
                    ..SecurityContext::default()
                }),
                ..Container::default()
            }],
            volumes: Some(vec![Volume {
                name: "logs".into(),
                host_path: Some(HostPathVolumeSource {
                    path: "/var/log".into(),
                    ..HostPathVolumeSource::default()
                }),
                ..Volume::default()
            }]),
            ..PodSpec::default()
        };
        let at = Timestamp::UNIX_EPOCH;
        let before = pod::findings(&spec);
        let initial = serde_json::to_value(Observation::compare(&pod, &before, None, at))?;
        assert_eq!(initial["initial"], true);
        assert_eq!(initial["podUid"], "pod-uid");
        assert_eq!(initial["added"][0]["field"], "hostNetwork");
        assert_eq!(initial["added"][1]["field"], "hostPid");
        assert_eq!(initial["added"][2]["field"], "hostIpc");
        assert_eq!(initial["added"][3]["path"], "/var/log");
        assert_eq!(initial["added"][4]["containerKind"], "app");
        assert!(!initial.to_string().contains("private-value"));
        assert!(Observation::compare(&pod, &before, Some(&before), at).is_none());

        spec.host_pid = None;
        spec.ephemeral_containers = Some(vec![EphemeralContainer {
            name: "debug".into(),
            ..EphemeralContainer::default()
        }]);
        let after = pod::findings(&spec);
        let change = serde_json::to_value(Observation::compare(&pod, &after, Some(&before), at))?;
        assert_eq!(change["initial"], false);
        assert_eq!(change["added"][0]["field"], "ephemeralContainer");
        assert_eq!(change["added"][0]["name"], "debug");
        assert_eq!(change["removed"][0]["field"], "hostPid");
        Ok(())
    }
}
