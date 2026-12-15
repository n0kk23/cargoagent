use uuid::Uuid;

use super::batch::{Batch, BatchError, Source};

pub(crate) struct AuditBatch(Batch);

impl AuditBatch {
    pub(crate) fn new(id: Uuid, payload: Vec<u8>) -> Result<Self, BatchError> {
        Batch::new(Source::KubernetesAudit, id, payload).map(Self)
    }
}

impl From<AuditBatch> for Batch {
    fn from(audit: AuditBatch) -> Self {
        audit.0
    }
}
