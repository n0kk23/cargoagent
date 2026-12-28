mod record;

use std::path::Path;
use std::time::Duration;

use tokio::sync::Notify;
use uuid::Uuid;

use crate::ingest::batch::Source;
use crate::ingest::delivery::{DeliveryQueue, Publisher};
use crate::ingest::export::{self, CollectError};

const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x84de_b5a9_0620_47f6_85f1_48a9_b049_ca25);

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
    report_interval: Duration,
) -> Result<(), CollectError> {
    export::collect(
        path,
        queue,
        ready,
        Source::Tetragon,
        BATCH_NAMESPACE,
        record::select,
        report_interval,
    )
    .await
}
