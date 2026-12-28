use futures::StreamExt;
use k8s_openapi::api::core::v1::{Event, ObjectReference};
use kube::runtime::{WatchStreamExt, watcher};
use kube::{Api, Client};
use serde::Serialize;
use tokio::sync::Notify;
use uuid::Uuid;

use super::WatchError;
use crate::ingest::batch::{Batch, BatchError, Source};
use crate::ingest::delivery::{DeliveryQueue, Publisher};

const EVENT_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0xf5ce_16cd_b27e_4d70_9dbe_dcea_4970_17c7);

#[derive(Serialize)]
struct Observation {
    events: [Event; 1],
}

pub(super) async fn watch<P: Publisher>(
    client: Client,
    node: &str,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
) -> Result<(), WatchError> {
    let api = Api::<Event>::all(client);
    // Core Event field selectors include the source component but exclude the host.
    let config = watcher::Config::default().fields("involvedObject.kind=Pod,source=kubelet");
    let stream = watcher(api, config).default_backoff();
    let mut stream = std::pin::pin!(stream);
    let mut ready = Some(ready);

    while let Some(update) = stream.next().await {
        match update {
            Ok(watcher::Event::InitApply(event) | watcher::Event::Apply(event)) => {
                let Some(observation) = Observation::from_event(event, node) else {
                    continue;
                };
                let payload = serde_json::to_vec(&observation)?;
                // The event UID stays fixed as Kubernetes updates the count and time.
                // Hash the projection so repeats reuse the ID and updated series are delivered.
                let id = Uuid::new_v5(&EVENT_BATCH_NAMESPACE, &payload);
                let batch = match Batch::new(Source::ImageObservation, id, payload) {
                    Ok(batch) => batch,
                    Err(BatchError::PayloadTooLarge) => {
                        tracing::warn!(node, "kubelet image observation exceeds the ingest limit");
                        continue;
                    }
                    Err(error) => return Err(error.into()),
                };
                queue.write(batch, None).await?;
            }
            Ok(watcher::Event::InitDone) => {
                if let Some(ready) = ready.take() {
                    ready.notify_one();
                }
                tracing::info!(node, "kubelet image event watch synchronized");
            }
            Ok(watcher::Event::Init | watcher::Event::Delete(_)) => {}
            Err(_) => tracing::warn!(node, "kubelet image event watch interrupted"),
        }
    }
    Err(WatchError::KubeletWatchEnded)
}

impl Observation {
    fn from_event(event: Event, node: &str) -> Option<Self> {
        let source = event.source?;
        let reference = event.involved_object;
        let field_path = reference.field_path?;
        let (group, container) = field_path.split_once('{')?;
        if source.host.as_deref() != Some(node)
            || source.component.as_deref() != Some("kubelet")
            || reference.kind.as_deref() != Some("Pod")
            || !matches!(
                group,
                "spec.containers" | "spec.initContainers" | "spec.ephemeralContainers"
            )
            || container.strip_suffix('}')?.is_empty()
            || (event.event_time.is_none()
                && event.first_timestamp.is_none()
                && event.metadata.creation_timestamp.is_none())
        {
            return None;
        }

        let reason = event.reason?;
        let message = image_message(&reason, event.message.as_deref()?)?;
        Some(Self {
            events: [Event {
                metadata: kube::core::ObjectMeta {
                    uid: Some(event.metadata.uid?),
                    creation_timestamp: event.metadata.creation_timestamp,
                    ..kube::core::ObjectMeta::default()
                },
                involved_object: ObjectReference {
                    kind: reference.kind,
                    name: Some(reference.name?),
                    namespace: Some(reference.namespace?),
                    uid: Some(reference.uid?),
                    field_path: Some(field_path),
                    ..ObjectReference::default()
                },
                source: Some(source),
                reason: Some(reason),
                message: Some(message),
                event_time: event.event_time,
                first_timestamp: event.first_timestamp,
                last_timestamp: event.last_timestamp,
                count: event.count,
                series: event.series,
                ..Event::default()
            }],
        })
    }
}

fn image_message(reason: &str, message: &str) -> Option<String> {
    let (prefix, rest) = message.split_once('"')?;
    let (image, suffix) = rest.split_once('"')?;
    if image.is_empty() {
        return None;
    }

    // Keep the kubelet phrase used by the backend and omit runtime error details.
    let suffix = match (reason, prefix) {
        ("Pulled", "Successfully pulled image ") | ("Failed", "Failed to pull image ") => "",
        ("Pulled", "Container image ") if suffix.starts_with(" already present on machine") => {
            " already present on machine"
        }
        _ => return None,
    };
    Some(format!("{prefix}\"{image}\"{suffix}"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use k8s_openapi::api::core::v1::EventSource;
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;

    #[test]
    fn test_image_event_keeps_node_identity_and_omits_runtime_error()
    -> Result<(), serde_json::Error> {
        let event = Event {
            metadata: kube::core::ObjectMeta {
                uid: Some("event-uid".into()),
                creation_timestamp: Some(Time(Timestamp::UNIX_EPOCH)),
                ..kube::core::ObjectMeta::default()
            },
            involved_object: ObjectReference {
                kind: Some("Pod".into()),
                name: Some("demo".into()),
                namespace: Some("apps".into()),
                uid: Some("pod-uid".into()),
                field_path: Some("spec.initContainers{init}".into()),
                ..ObjectReference::default()
            },
            source: Some(EventSource {
                component: Some("kubelet".into()),
                host: Some("worker".into()),
            }),
            reason: Some("Failed".into()),
            message: Some(
                r#"Failed to pull image "registry.example/app:1": runtime details"#.into(),
            ),
            count: Some(2),
            ..Event::default()
        };

        assert!(Observation::from_event(event.clone(), "other-worker").is_none());
        let payload = serde_json::to_value(Observation::from_event(event, "worker"))?;
        let observation = &payload["events"][0];
        assert_eq!(observation["metadata"]["uid"], "event-uid");
        assert_eq!(observation["involvedObject"]["uid"], "pod-uid");
        assert_eq!(observation["source"]["host"], "worker");
        assert_eq!(observation["count"], 2);
        assert_eq!(
            observation["message"],
            r#"Failed to pull image "registry.example/app:1""#
        );
        Ok(())
    }

    #[test]
    fn test_image_message_distinguishes_pull_and_cache_hit() {
        assert_eq!(
            image_message("Pulled", r#"Successfully pulled image "app:1" in 1s"#).as_deref(),
            Some(r#"Successfully pulled image "app:1""#),
        );
        assert_eq!(
            image_message(
                "Pulled",
                r#"Container image "app:1" already present on machine and can be accessed by the pod"#,
            )
            .as_deref(),
            Some(r#"Container image "app:1" already present on machine"#),
        );
        assert!(image_message("Failed", "Error: ImagePullBackOff").is_none());
    }
}
