use k8s_openapi::api::core::v1::{
    Container, ContainerState, ContainerStateTerminated, ContainerStatus, EphemeralContainer, Pod,
    PodSpec, PodStatus,
};
use kube::core::ObjectMeta;
use serde::Serialize;

#[derive(Serialize)]
pub(super) struct Snapshot {
    pod: Pod,
}

impl Snapshot {
    pub(super) fn from_pod(pod: Pod) -> Option<Self> {
        let spec = pod.spec?;
        let status = pod.status?;
        let containers = statuses(status.container_statuses);
        let init = statuses(status.init_container_statuses);
        let ephemeral = statuses(status.ephemeral_container_statuses);
        if containers.is_none() && init.is_none() && ephemeral.is_none() {
            return None;
        }

        // Send only what the backend uses to identify the Pod, container and image.
        // Container environment, arguments, annotations and termination messages
        // can contain application data and are excluded from the snapshot.
        Some(Self {
            pod: Pod {
                metadata: ObjectMeta {
                    name: pod.metadata.name,
                    namespace: pod.metadata.namespace,
                    uid: pod.metadata.uid,
                    ..ObjectMeta::default()
                },
                spec: Some(PodSpec {
                    node_name: spec.node_name,
                    containers: spec.containers.into_iter().map(container).collect(),
                    init_containers: spec
                        .init_containers
                        .map(|containers| containers.into_iter().map(container).collect()),
                    ephemeral_containers: spec.ephemeral_containers.map(|containers| {
                        containers
                            .into_iter()
                            .map(|container| EphemeralContainer {
                                name: container.name,
                                image: container.image,
                                image_pull_policy: container.image_pull_policy,
                                ..EphemeralContainer::default()
                            })
                            .collect()
                    }),
                    ..PodSpec::default()
                }),
                status: Some(PodStatus {
                    container_statuses: containers,
                    init_container_statuses: init,
                    ephemeral_container_statuses: ephemeral,
                    ..PodStatus::default()
                }),
            },
        })
    }
}

fn container(container: Container) -> Container {
    Container {
        name: container.name,
        image: container.image,
        image_pull_policy: container.image_pull_policy,
        ..Container::default()
    }
}

fn statuses(input: Option<Vec<ContainerStatus>>) -> Option<Vec<ContainerStatus>> {
    let observed: Vec<_> = input?
        .into_iter()
        .filter_map(|status| {
            let state = status.state.and_then(|state| {
                let running = state.running.filter(|running| running.started_at.is_some());
                let terminated = state.terminated.and_then(termination);
                (status.container_id.is_some() && (running.is_some() || terminated.is_some()))
                    .then_some(ContainerState {
                        running,
                        terminated,
                        waiting: None,
                    })
            });
            let last_state = status
                .last_state
                .and_then(|state| state.terminated)
                .and_then(termination)
                .filter(|terminated| terminated.container_id.is_some())
                .map(|terminated| ContainerState {
                    terminated: Some(terminated),
                    ..ContainerState::default()
                });
            (state.is_some() || last_state.is_some()).then_some(ContainerStatus {
                name: status.name,
                container_id: status.container_id,
                image: status.image,
                image_id: status.image_id,
                state,
                last_state,
                ..ContainerStatus::default()
            })
        })
        .collect();
    (!observed.is_empty()).then_some(observed)
}

fn termination(state: ContainerStateTerminated) -> Option<ContainerStateTerminated> {
    Some(ContainerStateTerminated {
        container_id: state.container_id,
        started_at: Some(state.started_at?),
        ..ContainerStateTerminated::default()
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use jiff::Timestamp;
    use k8s_openapi::api::core::v1::{ContainerStateRunning, EnvVar};
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::Time;
    use std::collections::BTreeMap;

    #[test]
    fn test_snapshot_keeps_image_identity_and_excludes_application_data()
    -> Result<(), serde_json::Error> {
        let pod = Pod {
            metadata: ObjectMeta {
                name: Some("demo".into()),
                namespace: Some("apps".into()),
                uid: Some("demo-uid".into()),
                annotations: Some(BTreeMap::from([(
                    "application.example/secret".into(),
                    "private-annotation".into(),
                )])),
                ..ObjectMeta::default()
            },
            spec: Some(PodSpec {
                node_name: Some("worker".into()),
                containers: vec![Container {
                    name: "app".into(),
                    image: Some("app:1".into()),
                    env: Some(vec![EnvVar {
                        name: "PRIVATE".into(),
                        value: Some("private-env".into()),
                        ..EnvVar::default()
                    }]),
                    ..Container::default()
                }],
                ..PodSpec::default()
            }),
            status: Some(PodStatus {
                container_statuses: Some(vec![ContainerStatus {
                    name: "app".into(),
                    image: "app:1".into(),
                    image_id: "app@sha256:afe".into(),
                    container_id: Some("containerd://app-id".into()),
                    state: Some(ContainerState {
                        running: Some(ContainerStateRunning {
                            started_at: Some(Time(Timestamp::UNIX_EPOCH)),
                        }),
                        ..ContainerState::default()
                    }),
                    last_state: Some(ContainerState {
                        terminated: Some(ContainerStateTerminated {
                            container_id: Some("containerd://previous".into()),
                            started_at: Some(Time(Timestamp::UNIX_EPOCH)),
                            message: Some("private-message".into()),
                            ..ContainerStateTerminated::default()
                        }),
                        ..ContainerState::default()
                    }),
                    ..ContainerStatus::default()
                }]),
                ..PodStatus::default()
            }),
        };

        let snapshot = serde_json::to_value(Snapshot::from_pod(pod))?;
        let status = &snapshot["pod"]["status"]["containerStatuses"][0];
        assert_eq!(status["imageID"], "app@sha256:afe");
        assert_eq!(
            status["state"]["running"]["startedAt"],
            "1970-01-01T00:00:00Z"
        );
        assert_eq!(
            status["lastState"]["terminated"]["containerID"],
            "containerd://previous"
        );
        assert!(status["lastState"]["terminated"].get("message").is_none());
        assert!(snapshot["pod"]["metadata"].get("annotations").is_none());
        assert!(
            snapshot["pod"]["spec"]["containers"][0]
                .get("env")
                .is_none()
        );
        Ok(())
    }
}
