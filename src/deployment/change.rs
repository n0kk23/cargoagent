use jiff::Timestamp;
use serde::Serialize;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Transition {
    pub(super) namespace: String,
    pub(super) deployment: String,
    pub(super) deployment_uid: String,
    pub(super) created_at: Timestamp,
    pub(super) observed_at: Timestamp,
    pub(super) previous_generation: i64,
    pub(super) generation: i64,
    pub(super) changes: Vec<Change>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum ChangeKind {
    Added,
    Removed,
    Modified,
}

impl ChangeKind {
    pub(super) fn between<T>(before: &[T], after: &[T]) -> Self {
        if before.is_empty() {
            Self::Added
        } else if after.is_empty() {
            Self::Removed
        } else {
            Self::Modified
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum Field {
    Env,
    EnvFrom,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Change {
    pub(super) container: String,
    pub(super) init: bool,
    pub(super) field: Field,
    pub(super) variable: Option<String>,
    pub(super) kind: ChangeKind,
    pub(super) before: Option<Vec<Reference>>,
    pub(super) after: Option<Vec<Reference>>,
}

#[derive(Clone, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) enum SourceKind {
    ConfigMap,
    Secret,
}

#[derive(Clone, PartialEq, Serialize)]
pub(super) struct Reference {
    pub(super) kind: SourceKind,
    pub(super) name: String,
    pub(super) key: Option<String>,
    pub(super) prefix: Option<String>,
    pub(super) optional: bool,
}
