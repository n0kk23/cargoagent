use thiserror::Error;
use uuid::Uuid;

use crate::ingest::batch::{Batch, BatchError, Source};
use crate::ingest::delivery::{DeliveryQueue, Publisher, SendError};

use super::change::Transition;

const DEPLOYMENT_BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x38a1_ffe0_af90_4180_a1d8_00b1_efe4_6308);

#[derive(Debug, Error)]
pub(crate) enum PrepareError {
    #[error("could not serialize the Deployment change")]
    Serialize(#[from] serde_json::Error),
    #[error(transparent)]
    Batch(#[from] BatchError),
}

impl TryFrom<&Transition> for Batch {
    type Error = PrepareError;

    fn try_from(change: &Transition) -> Result<Self, Self::Error> {
        let payload = serde_json::to_vec(change)?;
        let id = Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, &payload);
        Ok(Self::new(Source::DeploymentChange, id, payload)?)
    }
}

pub(super) async fn publish<P: Publisher>(
    queue: &DeliveryQueue<P>,
    change: &Transition,
) -> Result<(), SendError<PrepareError>> {
    let id = match queue.write(change, None).await {
        Ok(id) => id,
        Err(SendError::Prepare(PrepareError::Batch(BatchError::PayloadTooLarge))) => {
            let payload = serde_json::to_vec(change)
                .map_err(PrepareError::Serialize)
                .map_err(SendError::Prepare)?;
            let id = Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, &payload);
            tracing::error!(batch_id = %id, "Deployment change exceeds the ingest limit");
            return Ok(());
        }
        Err(error) => return Err(error),
    };

    tracing::info!(
        batch_id = %id,
        namespace = %change.namespace,
        deployment = %change.deployment,
        previous_generation = change.previous_generation,
        generation = change.generation,
        "Deployment change queued"
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::super::change::{Change, ChangeKind, Field, Reference, SourceKind};
    use super::*;

    #[test]
    fn test_batch_id_matches_serialized_transition() -> Result<(), PrepareError> {
        let change = Transition {
            namespace: "default".into(),
            deployment: "app".into(),
            deployment_uid: "deployment-uid".into(),
            created_at: jiff::Timestamp::UNIX_EPOCH,
            observed_at: jiff::Timestamp::UNIX_EPOCH,
            previous_generation: 2,
            generation: 3,
            changes: Vec::new(),
        };
        let payload = serde_json::to_vec(&change)?;
        let batch = Batch::try_from(&change)?;
        assert!(matches!(batch.source, Source::DeploymentChange));
        assert_eq!(
            batch.id,
            Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, &payload)
        );
        assert_eq!(batch.id, Batch::try_from(&change)?.id);
        Ok(())
    }

    #[test]
    fn test_batch_id_changes_with_observed_at_and_changes() -> Result<(), PrepareError> {
        let base = Transition {
            namespace: "default".into(),
            deployment: "app".into(),
            deployment_uid: "deployment-uid".into(),
            created_at: jiff::Timestamp::UNIX_EPOCH,
            observed_at: jiff::Timestamp::UNIX_EPOCH,
            previous_generation: 2,
            generation: 3,
            changes: Vec::new(),
        };
        let base_id = Batch::try_from(&base)?.id;

        let later = Transition {
            observed_at: jiff::Timestamp::UNIX_EPOCH + std::time::Duration::from_secs(1),
            ..base
        };
        let later_id = Batch::try_from(&later)?.id;
        assert_ne!(base_id, later_id);

        let with_change = Transition {
            changes: vec![Change {
                container: "app".into(),
                init: false,
                field: Field::Env,
                variable: Some("TOKEN".into()),
                kind: ChangeKind::Added,
                before: None,
                after: Some(vec![Reference {
                    kind: SourceKind::Secret,
                    name: "credentials".into(),
                    key: Some("token".into()),
                    prefix: None,
                    optional: false,
                }]),
            }],
            ..later
        };
        let change_id = Batch::try_from(&with_change)?.id;
        assert_ne!(base_id, change_id);
        assert_ne!(later_id, change_id);
        Ok(())
    }
}
