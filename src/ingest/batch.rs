use thiserror::Error;
use uuid::Uuid;

pub(crate) const MAX_PAYLOAD_BYTES: usize = 900_000;
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Source {
    KubernetesAudit,
    Tetragon,
    Hubble,
    DeploymentChange,
    ImageObservation,
    PodSecurity,
}

#[derive(Debug, Error)]
pub(crate) enum BatchError {
    #[error("batch ID must be a non-nil UUID")]
    NilId,
    #[error("batch payload is empty")]
    EmptyPayload,
    #[error("batch payload exceeds {MAX_PAYLOAD_BYTES} bytes")]
    PayloadTooLarge,
}

pub(crate) struct Batch {
    pub(crate) source: Source,
    pub(crate) id: Uuid,
    pub(crate) payload: Vec<u8>,
}

impl Batch {
    pub(crate) fn new(source: Source, id: Uuid, payload: Vec<u8>) -> Result<Self, BatchError> {
        if id.is_nil() {
            return Err(BatchError::NilId);
        }
        if payload.is_empty() {
            return Err(BatchError::EmptyPayload);
        }
        if payload.len() > MAX_PAYLOAD_BYTES {
            return Err(BatchError::PayloadTooLarge);
        }
        Ok(Self {
            source,
            id,
            payload,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_enforces_batch_invariants() {
        let mut rng = fastrand::Rng::with_seed(1);
        let byte = rng.u8(..);
        let id = Uuid::from_u128(rng.u128(1..));
        let source = Source::KubernetesAudit;
        assert!(matches!(
            Batch::new(source, Uuid::nil(), vec![byte]),
            Err(BatchError::NilId)
        ));

        assert!(matches!(
            Batch::new(source, id, vec![]),
            Err(BatchError::EmptyPayload)
        ));
        assert!(Batch::new(source, id, vec![byte; MAX_PAYLOAD_BYTES]).is_ok());
        assert!(matches!(
            Batch::new(source, id, vec![byte; MAX_PAYLOAD_BYTES + 1]),
            Err(BatchError::PayloadTooLarge)
        ));
    }
}
