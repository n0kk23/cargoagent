use std::collections::BTreeSet;

use k8s_openapi::api::core::v1::{PodSpec, SecurityContext};
use serde::Serialize;

#[derive(Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
enum Field {
    HostNetwork,
    HostPid,
    HostIpc,
    HostPath,
    Privileged,
    EphemeralContainer,
}

#[derive(Clone, Copy, Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
enum ContainerKind {
    App,
    Init,
    Ephemeral,
}

#[derive(Serialize, PartialEq, Eq, PartialOrd, Ord)]
#[serde(rename_all = "camelCase")]
pub(super) struct Finding {
    field: Field,
    name: Option<String>,
    path: Option<String>,
    container_kind: Option<ContainerKind>,
}

pub(super) fn findings(spec: &PodSpec) -> BTreeSet<Finding> {
    let mut findings = BTreeSet::new();
    for (enabled, field) in [
        (spec.host_network, Field::HostNetwork),
        (spec.host_pid, Field::HostPid),
        (spec.host_ipc, Field::HostIpc),
    ] {
        if enabled == Some(true) {
            findings.insert(Finding {
                field,
                name: None,
                path: None,
                container_kind: None,
            });
        }
    }
    for volume in spec.volumes.iter().flatten() {
        if let Some(source) = &volume.host_path {
            findings.insert(Finding {
                field: Field::HostPath,
                name: Some(volume.name.clone()),
                path: Some(source.path.clone()),
                container_kind: None,
            });
        }
    }
    for (containers, kind) in [
        (spec.containers.as_slice(), ContainerKind::App),
        (
            spec.init_containers.as_deref().unwrap_or_default(),
            ContainerKind::Init,
        ),
    ] {
        for container in containers {
            if matches!(
                container.security_context,
                Some(SecurityContext {
                    privileged: Some(true),
                    ..
                })
            ) {
                findings.insert(Finding {
                    field: Field::Privileged,
                    name: Some(container.name.clone()),
                    path: None,
                    container_kind: Some(kind),
                });
            }
        }
    }
    for container in spec.ephemeral_containers.iter().flatten() {
        findings.insert(Finding {
            field: Field::EphemeralContainer,
            name: Some(container.name.clone()),
            path: None,
            container_kind: Some(ContainerKind::Ephemeral),
        });
        if matches!(
            container.security_context,
            Some(SecurityContext {
                privileged: Some(true),
                ..
            })
        ) {
            findings.insert(Finding {
                field: Field::Privileged,
                name: Some(container.name.clone()),
                path: None,
                container_kind: Some(ContainerKind::Ephemeral),
            });
        }
    }
    findings
}
