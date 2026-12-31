use std::error::Error as StdError;
use std::future::Future;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::Duration;

use jiff::Timestamp;
use thiserror::Error;
use tokio::sync::Notify;
use tokio::time::{Instant, MissedTickBehavior, interval, sleep};
use uuid::Uuid;

use super::batch::Batch;
use super::export::Checkpoint;
use super::spool::{QueueBackpressure, Spool};

pub(crate) const REPLAY_INTERVAL: Duration = Duration::from_secs(5);
pub(crate) const MAX_REPLAY_INTERVAL: Duration = Duration::from_secs(60);

#[derive(Debug)]
pub(crate) struct Receipt {
    pub(crate) batch_id: Uuid,
    pub(crate) duplicate: bool,
}

pub(crate) trait Publisher {
    type Error: StdError + 'static;

    fn publish(&self, batch: Batch) -> impl Future<Output = Result<Receipt, Self::Error>> + Send;

    // True only when the receiver explicitly rejected this batch before accepting it.
    fn is_permanent_rejection(_: &Self::Error) -> bool {
        false
    }
}

#[derive(Debug, Error)]
pub(crate) enum SendError<B: StdError + 'static> {
    #[error(transparent)]
    Prepare(B),
    #[error("could not queue the batch on disk: {0}")]
    Spool(#[from] io::Error),
}

#[derive(Debug, Error)]
pub(crate) enum DeliveryError<P: StdError + 'static> {
    #[error("could not deliver queued batch {batch_id}: {error}")]
    Publish {
        batch_id: Uuid,
        #[source]
        error: P,
    },
    #[error("queued batch {batch_id} was quarantined: {error}")]
    Rejected {
        batch_id: Uuid,
        #[source]
        error: P,
    },
    #[error("receipt batch ID does not match")]
    ReceiptMismatch,
    #[error("could not access the disk queue: {0}")]
    Spool(#[from] io::Error),
}

enum Delivery<P> {
    Accepted(Receipt),
    Quarantined { batch_id: Uuid, error: P },
}

pub(crate) struct DeliveryQueue<P> {
    publisher: P,
    pub(super) spool: Spool,
    pub(super) discarded_export_records: AtomicU64,
    queued: Notify,
    retrying: AtomicBool,
    waiting_writers: AtomicUsize,
    wait_millis: AtomicU64,
}

pub(crate) struct QueueDiagnostics {
    pub(crate) bytes: u64,
    pub(crate) batches: usize,
    pub(crate) unacknowledged: Option<Duration>,
    pub(crate) discarded_records: Option<u64>,
}

struct SpaceWait<'a> {
    started: Instant,
    waiting_writers: &'a AtomicUsize,
    wait_millis: &'a AtomicU64,
}

impl Drop for SpaceWait<'_> {
    fn drop(&mut self) {
        let millis = u64::try_from(self.started.elapsed().as_millis()).unwrap_or(u64::MAX);
        self.wait_millis.fetch_add(millis, Ordering::Relaxed);
        self.waiting_writers.fetch_sub(1, Ordering::Relaxed);
    }
}

impl<P: Publisher> DeliveryQueue<P> {
    pub(crate) fn new(publisher: P, spool: Spool) -> Self {
        Self {
            publisher,
            spool,
            discarded_export_records: AtomicU64::new(0),
            queued: Notify::new(),
            retrying: AtomicBool::new(false),
            waiting_writers: AtomicUsize::new(0),
            wait_millis: AtomicU64::new(0),
        }
    }

    pub(crate) async fn diagnostics(&self, reads_export: bool) -> io::Result<QueueDiagnostics> {
        let status = self.spool.status().await?;
        let unacknowledged = status.oldest_age.map(|oldest| {
            status.last_acknowledged_at.map_or(oldest, |ack| {
                let since_ack = Timestamp::now()
                    .duration_since(ack)
                    .as_secs()
                    .max(0)
                    .unsigned_abs();
                oldest.min(Duration::from_secs(since_ack))
            })
        });
        Ok(QueueDiagnostics {
            bytes: status.bytes,
            batches: status.files,
            unacknowledged,
            discarded_records: reads_export
                .then(|| self.discarded_export_records.load(Ordering::Relaxed)),
        })
    }

    pub(crate) async fn write<T>(
        &self,
        event: T,
        checkpoint: Option<Checkpoint>,
    ) -> Result<Uuid, SendError<T::Error>>
    where
        T: TryInto<Batch>,
        T::Error: StdError + 'static,
    {
        let batch = Arc::new(event.try_into().map_err(SendError::Prepare)?);
        let checkpoint = checkpoint.map(Arc::new);
        let id = batch.id;
        loop {
            // Capture broadcasts before appending so a concurrent removal cannot be missed.
            let space_available = self.spool.space_available.notified();
            match self
                .spool
                .append(Arc::clone(&batch), checkpoint.clone())
                .await
            {
                Ok(()) => break,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
                    ) =>
                {
                    let reason = match error
                        .get_ref()
                        .and_then(|cause| cause.downcast_ref::<QueueBackpressure>())
                    {
                        Some(QueueBackpressure::Limit) => "configured_limit",
                        Some(QueueBackpressure::AwaitingQuarantine) => "awaiting_quarantine",
                        None => "filesystem",
                    };
                    tracing::warn!(
                        batch_id = %id,
                        reason,
                        %error,
                        "Disk queue write blocked; waiting to retry"
                    );
                    self.waiting_writers.fetch_add(1, Ordering::Relaxed);
                    // A webhook can give up while blocked. Account for that wait on drop.
                    let _wait = SpaceWait {
                        started: Instant::now(),
                        waiting_writers: &self.waiting_writers,
                        wait_millis: &self.wait_millis,
                    };
                    tokio::select! {
                        () = space_available => {},
                        () = sleep(REPLAY_INTERVAL) => {},
                    }
                }
                Err(error) => return Err(error.into()),
            }
        }
        self.queued.notify_one();
        Ok(id)
    }

    pub(crate) async fn flush(&self, id: Uuid) -> Result<Option<Receipt>, DeliveryError<P::Error>> {
        while let Some(delivery) = self.deliver_next().await? {
            match delivery {
                Delivery::Accepted(receipt) if receipt.batch_id == id => return Ok(Some(receipt)),
                Delivery::Quarantined { batch_id, error } if batch_id == id => {
                    return Err(DeliveryError::Rejected { batch_id, error });
                }
                _ => {}
            }
        }
        Ok(None)
    }

    pub(crate) async fn import(
        &self,
        batch: Batch,
    ) -> Result<Option<Receipt>, DeliveryError<P::Error>> {
        let id = batch.id;
        let batch = Arc::new(batch);
        let mut drained = false;
        loop {
            match self.spool.append(Arc::clone(&batch), None).await {
                Ok(()) => return self.flush(id).await,
                Err(error)
                    if !drained
                        && matches!(
                            error.kind(),
                            io::ErrorKind::StorageFull | io::ErrorKind::QuotaExceeded
                        ) =>
                {
                    // Even without a receipt, replay may have freed space by quarantining a batch.
                    drained = self.deliver_next().await?.is_none();
                }
                Err(error) => return Err(error.into()),
            }
        }
    }

    async fn deliver_next(&self) -> Result<Option<Delivery<P::Error>>, DeliveryError<P::Error>> {
        let Some(batch) = self.spool.front().await? else {
            return Ok(None);
        };
        let id = batch.id;
        let receipt = match self.publisher.publish(batch).await {
            Ok(receipt) => receipt,
            Err(error) if P::is_permanent_rejection(&error) => {
                self.spool.quarantine(id, error.to_string()).await?;
                return Ok(Some(Delivery::Quarantined {
                    batch_id: id,
                    error,
                }));
            }
            Err(error) => {
                return Err(DeliveryError::Publish {
                    batch_id: id,
                    error,
                });
            }
        };
        if receipt.batch_id != id {
            return Err(DeliveryError::ReceiptMismatch);
        }
        self.spool.acknowledge(id).await?;
        tracing::debug!(batch_id = %id, duplicate = receipt.duplicate, "Queued batch accepted");
        Ok(Some(Delivery::Accepted(receipt)))
    }

    #[cfg(test)]
    pub(crate) async fn replay(&self) -> bool {
        loop {
            match self.deliver_next().await {
                Ok(Some(_)) => {}
                Ok(None) => return true,
                Err(_) => return false,
            }
        }
    }

    pub(crate) async fn replay_forever(&self) {
        let mut retry_delay = REPLAY_INTERVAL;
        loop {
            match self.deliver_next().await {
                Ok(Some(_)) => {
                    self.retrying.store(false, Ordering::Relaxed);
                    retry_delay = REPLAY_INTERVAL;
                }
                Ok(None) => {
                    self.retrying.store(false, Ordering::Relaxed);
                    retry_delay = REPLAY_INTERVAL;
                    tokio::select! {
                        () = self.queued.notified() => {},
                        () = sleep(REPLAY_INTERVAL) => {},
                    }
                }
                Err(error) => {
                    self.retrying.store(true, Ordering::Relaxed);
                    tracing::warn!(%error, retry_seconds = retry_delay.as_secs(), "Queued batch delivery failed");
                    sleep(retry_delay).await;
                    retry_delay = (retry_delay * 2).min(MAX_REPLAY_INTERVAL);
                }
            }
        }
    }

    pub(crate) async fn report_forever(
        &self,
        source: &str,
        export_path: Option<&Path>,
        cadence: Duration,
    ) {
        let mut ticker = interval(cadence);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
        loop {
            ticker.tick().await;
            let status = match self.spool.status().await {
                Ok(status) => status,
                Err(error) => {
                    tracing::warn!(source, %error, "Could not read disk queue status");
                    continue;
                }
            };
            let input_file = match export_path {
                Some(path) => match tokio::fs::metadata(path).await {
                    Ok(metadata) if metadata.is_file() => "available",
                    Err(error) if error.kind() == io::ErrorKind::NotFound => "missing",
                    _ => "unavailable",
                },
                None => "not_applicable",
            };
            let delivery = if self.retrying.load(Ordering::Relaxed) {
                "retrying"
            } else if status.files == 0 {
                "empty"
            } else {
                "pending"
            };
            tracing::info!(
                source,
                input_file,
                delivery,
                bytes = status.bytes,
                limit_bytes = status.max_bytes,
                batches = status.files,
                limit_files = status.max_files,
                oldest_batch_age_seconds = status.oldest_age.map(|age| age.as_secs()),
                last_acknowledged_at = ?status.last_acknowledged_at,
                waiting_writers = self.waiting_writers.load(Ordering::Relaxed),
                space_wait_millis_total = self.wait_millis.load(Ordering::Relaxed),
                quarantined_files = status.quarantined_files,
                spool_quarantined_batches_total = status.quarantined_total,
                "Collector status"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::fs;
    use std::future::ready;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering};

    use tokio::time::timeout;

    use super::*;
    use crate::ingest::audit::AuditBatch;
    use crate::ingest::batch::MAX_PAYLOAD_BYTES;
    use crate::ingest::spool::{DEFAULT_MAX_FILES, TEST_SPOOL_LIMIT_BYTES};

    // Restrict the fixture to a single queued batch file to exercise file-count backpressure.
    const SINGLE_BATCH_QUEUE_FILES: usize = 1;

    struct PublisherStub(Uuid);

    #[derive(Default)]
    struct RecordingPublisher(Mutex<Vec<Uuid>>);

    impl Publisher for RecordingPublisher {
        type Error = io::Error;

        fn publish(
            &self,
            batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            ready(
                self.0
                    .lock()
                    .map_err(|_| io::Error::other("recording lock poisoned"))
                    .map(|mut ids| {
                        ids.push(batch.id);
                        Receipt {
                            batch_id: batch.id,
                            duplicate: false,
                        }
                    }),
            )
        }
    }

    #[tokio::test]
    async fn test_one_shot_import_drains_a_full_spool() -> Result<(), Box<dyn StdError>> {
        // Room for one maximum-sized payload and its header, in bytes.
        const SINGLE_BATCH_QUEUE_BYTES: u64 = MAX_PAYLOAD_BYTES as u64 + 64;
        let directory = tempfile::tempdir()?;
        let queue = DeliveryQueue::new(
            RecordingPublisher::default(),
            Spool::open(
                directory.path().into(),
                "spool".into(),
                SINGLE_BATCH_QUEUE_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        let older = Uuid::from_u128(1);
        let newer = Uuid::from_u128(2);
        let payload = vec![b'a'; MAX_PAYLOAD_BYTES];
        queue
            .write(AuditBatch::new(older, payload.clone())?, None)
            .await?;
        let receipt = queue
            .import(AuditBatch::new(newer, payload)?.into())
            .await?
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        assert_eq!(receipt.batch_id, newer);
        assert_eq!(
            queue
                .publisher
                .0
                .into_inner()
                .map_err(|_| io::Error::other("recording lock poisoned"))?,
            [older, newer],
        );
        assert!(queue.spool.front().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_one_shot_import_recovers_from_a_truncated_copy_of_the_same_batch()
    -> Result<(), Box<dyn StdError>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let spool = Spool::open(
            directory.path().into(),
            "spool".into(),
            TEST_SPOOL_LIMIT_BYTES,
            SINGLE_BATCH_QUEUE_FILES,
            "test".into(),
        )
        .await?;
        let queue = DeliveryQueue::new(RecordingPublisher::default(), spool);
        let id = Uuid::from_u128(1);
        let payload = b"audit".to_vec();
        queue
            .write(AuditBatch::new(id, payload.clone())?, None)
            .await?;
        let record = fs::read_dir(path)?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .map(|file| file.path())
            .find(|file| {
                file.extension()
                    .is_some_and(|extension| extension == "batch")
            })
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        fs::write(record, [])?;

        let receipt = queue.import(AuditBatch::new(id, payload)?.into()).await?;
        assert_eq!(receipt.map(|receipt| receipt.batch_id), Some(id));
        assert_eq!(
            queue
                .publisher
                .0
                .into_inner()
                .map_err(|_| io::Error::other("recording lock poisoned"))?,
            [id],
        );
        Ok(())
    }

    impl Publisher for PublisherStub {
        type Error = Infallible;

        fn publish(
            &self,
            _batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            ready(Ok(Receipt {
                batch_id: self.0,
                duplicate: true,
            }))
        }
    }

    #[tokio::test]
    async fn test_accepts_a_matching_receipt_and_rejects_a_mismatch()
    -> Result<(), Box<dyn StdError>> {
        let mut rng = fastrand::Rng::with_seed(1);
        let id = Uuid::from_u128(rng.u128(1..));
        let payload = vec![rng.u8(..)];
        let directory = tempfile::tempdir()?;
        let queue = DeliveryQueue::new(
            PublisherStub(Uuid::nil()),
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        let batch = AuditBatch::new(id, payload)?;
        assert_eq!(queue.write(batch, None).await?, id);
        assert!(matches!(
            queue.flush(id).await,
            Err(DeliveryError::ReceiptMismatch)
        ));
        drop(queue);

        let queue = DeliveryQueue::new(
            PublisherStub(id),
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        let receipt = queue
            .flush(id)
            .await?
            .ok_or_else(|| io::Error::from(io::ErrorKind::NotFound))?;
        assert_eq!(receipt.batch_id, id);
        assert!(receipt.duplicate);
        assert!(queue.flush(id).await?.is_none());
        Ok(())
    }

    struct RecoveringPublisher {
        available: AtomicBool,
        observed: Notify,
    }

    impl Publisher for RecoveringPublisher {
        type Error = io::Error;

        fn publish(
            &self,
            batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            assert_eq!(batch.payload, b"persisted audit");
            let result = if self.available.load(Ordering::Relaxed) {
                Ok(Receipt {
                    batch_id: batch.id,
                    duplicate: false,
                })
            } else {
                Err(io::ErrorKind::ConnectionRefused.into())
            };
            self.observed.notify_one();
            ready(result)
        }
    }

    #[tokio::test]
    async fn test_replays_a_failed_delivery_after_reopening_the_queue()
    -> Result<(), Box<dyn StdError>> {
        let directory = tempfile::tempdir()?;
        let id = Uuid::from_u128(1);
        let queue = DeliveryQueue::new(
            RecoveringPublisher {
                available: AtomicBool::new(false),
                observed: Notify::new(),
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        queue
            .write(AuditBatch::new(id, b"persisted audit".to_vec())?, None)
            .await?;
        assert!(!queue.replay().await);
        assert_eq!(queue.spool.front().await?.map(|batch| batch.id), Some(id));
        drop(queue);

        let queue = DeliveryQueue::new(
            RecoveringPublisher {
                available: AtomicBool::new(true),
                observed: Notify::new(),
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        assert!(queue.replay().await);
        assert!(queue.spool.front().await?.is_none());
        Ok(())
    }

    #[tokio::test]
    async fn test_retries_in_the_background_when_the_backend_recovers()
    -> Result<(), Box<dyn StdError>> {
        let directory = tempfile::tempdir()?;
        let queue = DeliveryQueue::new(
            RecoveringPublisher {
                available: AtomicBool::new(false),
                observed: Notify::new(),
            },
            Spool::open(
                directory.path().into(),
                "spool".into(),
                TEST_SPOOL_LIMIT_BYTES,
                DEFAULT_MAX_FILES,
                "test".into(),
            )
            .await?,
        );
        let id = Uuid::from_u128(1);
        let scenario = async {
            queue
                .write(AuditBatch::new(id, b"persisted audit".to_vec())?, None)
                .await?;
            queue.publisher.observed.notified().await;
            assert_eq!(queue.spool.front().await?.map(|batch| batch.id), Some(id));
            queue.publisher.available.store(true, Ordering::Relaxed);
            queue.publisher.observed.notified().await;
            while queue.spool.front().await?.is_some() {
                sleep(Duration::from_millis(10)).await;
            }
            Ok(())
        };
        tokio::select! {
            () = queue.replay_forever() => Err(io::Error::other("replay stopped").into()),
            result = timeout(REPLAY_INTERVAL * 3, scenario) => result?,
        }
    }
}
