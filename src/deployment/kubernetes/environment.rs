use std::collections::{BTreeMap, BTreeSet};

use jiff::Timestamp;
use k8s_openapi::api::apps::v1::Deployment;
use k8s_openapi::api::core::v1::{Container, EnvFromSource, EnvVarSource};

use crate::deployment::change::{Change, ChangeKind, Field, Reference, SourceKind, Transition};
use crate::secret::Secret;

pub(super) struct Snapshot {
    pub(super) uid: String,
    name: String,
    namespace: String,
    created_at: Timestamp,
    generation: i64,
    containers: BTreeMap<ContainerKey, Environment>,
}

#[derive(Eq, Ord, PartialEq, PartialOrd)]
struct ContainerKey {
    init: bool,
    name: String,
}

#[derive(Default)]
struct Environment {
    variables: BTreeMap<String, Vec<EnvValue>>,
    sources: Vec<Reference>,
}

#[derive(PartialEq)]
struct EnvValue {
    literal: Secret<String>,
    source: Option<EnvVarSource>,
}

impl Snapshot {
    pub(super) fn from_deployment(deployment: Deployment) -> Option<Self> {
        let metadata = deployment.metadata;
        let pod = deployment.spec?.template.spec?;
        let containers = pod
            .containers
            .into_iter()
            .map(|container| (false, container))
            .chain(
                pod.init_containers
                    .into_iter()
                    .flatten()
                    .map(|container| (true, container)),
            )
            .map(|(init, container)| {
                let name = container.name.clone();
                (
                    ContainerKey { init, name },
                    Environment::from_container(container),
                )
            })
            .collect();

        Some(Self {
            uid: metadata.uid?,
            name: metadata.name?,
            namespace: metadata.namespace?,
            created_at: metadata.creation_timestamp?.0,
            generation: metadata.generation?,
            containers,
        })
    }

    pub(super) fn compare(&self, current: &Self, observed_at: Timestamp) -> Option<Transition> {
        if self.uid != current.uid || self.generation <= 0 || self.generation >= current.generation
        {
            return None;
        }

        let empty = Environment::default();
        let mut changes = Vec::new();
        for key in self
            .containers
            .keys()
            .chain(current.containers.keys())
            .collect::<BTreeSet<_>>()
        {
            let before = self.containers.get(key).unwrap_or(&empty);
            let after = current.containers.get(key).unwrap_or(&empty);
            before.compare(after, key, &mut changes);
        }

        if changes.is_empty() {
            return None;
        }
        Some(Transition {
            namespace: current.namespace.clone(),
            deployment: current.name.clone(),
            deployment_uid: current.uid.clone(),
            created_at: current.created_at,
            observed_at,
            previous_generation: self.generation,
            generation: current.generation,
            changes,
        })
    }
}

impl Environment {
    fn from_container(container: Container) -> Self {
        let mut variables = BTreeMap::<_, Vec<_>>::new();
        for variable in container.env.into_iter().flatten() {
            variables.entry(variable.name).or_default().push(EnvValue {
                literal: Secret::new(variable.value.unwrap_or_default()),
                source: variable.value_from,
            });
        }

        Self {
            variables,
            sources: container
                .env_from
                .into_iter()
                .flatten()
                .filter_map(env_from_reference)
                .collect(),
        }
    }

    fn compare(&self, current: &Self, key: &ContainerKey, changes: &mut Vec<Change>) {
        for variable in self
            .variables
            .keys()
            .chain(current.variables.keys())
            .collect::<BTreeSet<_>>()
        {
            let before = self.variables.get(variable).map_or(&[][..], Vec::as_slice);
            let after = current
                .variables
                .get(variable)
                .map_or(&[][..], Vec::as_slice);
            if before == after {
                continue;
            }
            changes.push(Change {
                container: key.name.clone(),
                init: key.init,
                field: Field::Env,
                variable: Some(variable.clone()),
                kind: ChangeKind::between(before, after),
                before: references(before),
                after: references(after),
            });
        }

        if self.sources != current.sources {
            changes.push(Change {
                container: key.name.clone(),
                init: key.init,
                field: Field::EnvFrom,
                variable: None,
                kind: ChangeKind::between(&self.sources, &current.sources),
                before: (!self.sources.is_empty()).then(|| self.sources.clone()),
                after: (!current.sources.is_empty()).then(|| current.sources.clone()),
            });
        }
    }
}

fn references(values: &[EnvValue]) -> Option<Vec<Reference>> {
    let references: Vec<_> = values
        .iter()
        .filter_map(|value| {
            let source = value.source.as_ref()?;
            if let Some(reference) = &source.config_map_key_ref {
                Some(Reference {
                    kind: SourceKind::ConfigMap,
                    name: reference.name.clone(),
                    key: Some(reference.key.clone()),
                    prefix: None,
                    optional: reference.optional.unwrap_or_default(),
                })
            } else {
                let reference = source.secret_key_ref.as_ref()?;
                Some(Reference {
                    kind: SourceKind::Secret,
                    name: reference.name.clone(),
                    key: Some(reference.key.clone()),
                    prefix: None,
                    optional: reference.optional.unwrap_or_default(),
                })
            }
        })
        .collect();
    (!references.is_empty()).then_some(references)
}

fn env_from_reference(source: EnvFromSource) -> Option<Reference> {
    let (kind, name, optional) = if let Some(reference) = source.config_map_ref {
        (SourceKind::ConfigMap, reference.name, reference.optional)
    } else {
        let reference = source.secret_ref?;
        (SourceKind::Secret, reference.name, reference.optional)
    };

    Some(Reference {
        kind,
        name,
        key: None,
        prefix: source.prefix.filter(|prefix| !prefix.is_empty()),
        optional: optional.unwrap_or_default(),
    })
}

#[cfg(test)]
mod tests {
    use k8s_openapi::api::apps::v1::DeploymentSpec;
    use k8s_openapi::api::core::v1::{
        ConfigMapEnvSource, EnvVar, PodSpec, PodTemplateSpec, SecretKeySelector,
    };
    use k8s_openapi::apimachinery::pkg::apis::meta::v1::{ObjectMeta, Time};
    use serde_json::json;

    use super::*;

    #[test]
    fn test_reports_redacted_changes_in_both_container_kinds()
    -> Result<(), Box<dyn std::error::Error>> {
        let at = "2026-12-09T10:00:00Z".parse()?;
        let mut rng = fastrand::Rng::with_seed(1);
        let mut updated = deployment(&mut rng, at);
        let before =
            Snapshot::from_deployment(updated.clone()).ok_or("missing initial snapshot")?;
        updated.metadata.generation = Some(2);
        let pod = pod_mut(&mut updated).ok_or("missing pod spec")?;
        let app = pod.containers.first_mut().ok_or("missing app container")?;
        let app_name = app.name.clone();
        let env = app.env.as_mut().ok_or("missing environment")?;
        env.first_mut().ok_or("missing literal")?.value =
            Some(format!("updated-{:x}", rng.u128(..)));
        let credentials = format!("credentials-{:x}", rng.u32(..));
        env.push(EnvVar {
            name: "TOKEN".into(),
            value_from: Some(EnvVarSource {
                secret_key_ref: Some(SecretKeySelector {
                    name: credentials.clone(),
                    key: "token".into(),
                    optional: Some(true),
                }),
                ..Default::default()
            }),
            ..Default::default()
        });
        let setup = pod
            .init_containers
            .as_mut()
            .and_then(|containers| containers.first_mut())
            .ok_or("missing init container")?;
        let setup_name = setup.name.clone();
        setup.env_from = None;
        let updated = Snapshot::from_deployment(updated).ok_or("missing updated snapshot")?;
        let change = before.compare(&updated, at).ok_or("expected changes")?;

        assert_eq!(
            serde_json::to_value(change)?,
            json!({
                "namespace": before.namespace,
                "deployment": before.name,
                "deploymentUid": before.uid,
                "createdAt": "2026-12-09T10:00:00Z",
                "observedAt": "2026-12-09T10:00:00Z",
                "previousGeneration": 1,
                "generation": 2,
                "changes": [
                    {"container": app_name, "init": false, "field": "env", "variable": "LITERAL", "kind": "modified",
                     "before": null, "after": null},
                    {"container": app_name, "init": false, "field": "env", "variable": "TOKEN", "kind": "added", "before": null,
                     "after": [{"kind": "secret", "name": credentials, "key": "token", "prefix": null, "optional": true}]},
                    {"container": setup_name, "init": true, "field": "envFrom", "variable": null, "kind": "removed", "after": null,
                     "before": [{"kind": "configMap", "name": "settings", "key": null, "prefix": "SETUP_", "optional": false}]}
                ]
            })
        );
        Ok(())
    }

    #[test]
    fn test_ignores_unchanged_environment_same_generation_and_recreated_deployment()
    -> Result<(), Box<dyn std::error::Error>> {
        let at = "2026-12-09T10:00:00Z".parse()?;
        let mut rng = fastrand::Rng::with_seed(2);
        let original = deployment(&mut rng, at);
        let previous = Snapshot::from_deployment(original.clone()).ok_or("missing snapshot")?;
        let mut unchanged = original.clone();
        unchanged.metadata.generation = Some(2);

        let mut same_generation = original;
        let pod = pod_mut(&mut same_generation).ok_or("missing pod spec")?;
        let literal = pod
            .containers
            .first_mut()
            .and_then(|container| container.env.as_mut())
            .and_then(|env| env.first_mut())
            .ok_or("missing literal")?;
        literal.value = Some(format!("updated-{:x}", rng.u128(..)));

        let mut recreated = same_generation.clone();
        recreated.metadata.uid = Some(format!("recreated-{:x}", rng.u128(..)));
        recreated.metadata.generation = Some(2);

        for current in [unchanged, same_generation, recreated] {
            let current = Snapshot::from_deployment(current).ok_or("missing snapshot")?;
            assert!(previous.compare(&current, at).is_none());
        }
        Ok(())
    }

    fn pod_mut(deployment: &mut Deployment) -> Option<&mut PodSpec> {
        deployment.spec.as_mut()?.template.spec.as_mut()
    }

    fn deployment(rng: &mut fastrand::Rng, at: Timestamp) -> Deployment {
        let app = Container {
            name: format!("app-{:x}", rng.u32(..)),
            env: Some(vec![EnvVar {
                name: "LITERAL".into(),
                value: Some(format!("literal-{:x}", rng.u128(..))),
                ..Default::default()
            }]),
            ..Default::default()
        };
        let setup = Container {
            name: format!("setup-{:x}", rng.u32(..)),
            env_from: Some(vec![EnvFromSource {
                prefix: Some("SETUP_".into()),
                config_map_ref: Some(ConfigMapEnvSource {
                    name: "settings".into(),
                    optional: None,
                }),
                ..Default::default()
            }]),
            ..Default::default()
        };
        Deployment {
            metadata: ObjectMeta {
                name: Some(format!("deployment-{:x}", rng.u32(..))),
                namespace: Some(format!("namespace-{:x}", rng.u32(..))),
                uid: Some(uuid::Uuid::from_u128(rng.u128(1..)).to_string()),
                generation: Some(1),
                creation_timestamp: Some(Time(at)),
                ..Default::default()
            },
            spec: Some(DeploymentSpec {
                template: PodTemplateSpec {
                    spec: Some(PodSpec {
                        containers: vec![app],
                        init_containers: Some(vec![setup]),
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                ..Default::default()
            }),
            status: None,
        }
    }
}
