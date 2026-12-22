use sha1_smol::Sha1;
use thiserror::Error;
use uuid::{Builder, Bytes, Uuid};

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
        let id = batch_id(
            &change.deployment_uid,
            change.previous_generation,
            change.generation,
        );
        Ok(Self::new(Source::DeploymentChange, id, payload)?)
    }
}

pub(super) async fn publish<P: Publisher>(
    queue: &DeliveryQueue<P>,
    change: &Transition,
) -> Result<(), SendError<PrepareError>> {
    let id = match queue.write(change).await {
        Ok(id) => id,
        Err(SendError::Prepare(PrepareError::Batch(BatchError::PayloadTooLarge))) => {
            let id = batch_id(
                &change.deployment_uid,
                change.previous_generation,
                change.generation,
            );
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

fn batch_id(deployment_uid: &str, previous_generation: i64, generation: i64) -> Uuid {
    let mut hash = Sha1::new();
    let mut number = itoa::Buffer::new();

    // The key is the deployment UID and the two generation numbers, separated by slashes.
    hash.update(DEPLOYMENT_BATCH_NAMESPACE.as_bytes());
    hash.update(deployment_uid.as_bytes());
    hash.update(b"/");
    hash.update(number.format(previous_generation).as_bytes());
    hash.update(b"/");
    hash.update(number.format(generation).as_bytes());

    let digest = hash.digest().bytes();
    let mut bytes = Bytes::default();
    let uuid_length = bytes.len();
    // The 20-byte SHA-1 digest always contains the 16 bytes required by UUIDv5.
    bytes.copy_from_slice(&digest[..uuid_length]);
    Builder::from_sha1_bytes(bytes).into_uuid()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_batch_id_uses_the_deployment_uid_and_generations() -> Result<(), PrepareError> {
        for (uid, previous, current, key) in [
            ("deployment-uid", 2, 3, "deployment-uid/2/3"),
            (
                "deployment/例",
                i64::MIN,
                i64::MAX,
                "deployment/例/-9223372036854775808/9223372036854775807",
            ),
            ("", 0, 1, "/0/1"),
        ] {
            let change = Transition {
                namespace: "default".into(),
                deployment: "app".into(),
                deployment_uid: uid.into(),
                created_at: jiff::Timestamp::UNIX_EPOCH,
                observed_at: jiff::Timestamp::UNIX_EPOCH,
                previous_generation: previous,
                generation: current,
                changes: Vec::new(),
            };
            let batch = Batch::try_from(&change)?;
            assert!(matches!(batch.source, Source::DeploymentChange));
            assert_eq!(
                batch.id,
                Uuid::new_v5(&DEPLOYMENT_BATCH_NAMESPACE, key.as_bytes())
            );
        }
        Ok(())
    }
}
