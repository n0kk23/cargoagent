use std::ffi::OsString;
use std::fs::Metadata;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::Ordering;
use std::time::{Duration, SystemTime};

use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::fs::{self, File};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader, SeekFrom};
use tokio::sync::Notify;
use tokio::time::Instant;
use uuid::Uuid;

use super::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES, Source};
use super::delivery::{DeliveryQueue, Publisher, SendError};

/// Maximum records per outgoing batch.
const MAX_BATCH_EVENTS: usize = 500;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Clone, Copy, Debug, Error, PartialEq, Eq)]
pub(crate) enum RecordSkip {
    #[error("event outside the collector's scope")]
    Filtered,
    #[error("invalid export JSON or field type")]
    InvalidRecord,
    #[error("missing a required event field")]
    MissingField,
    #[error("invalid event field value")]
    InvalidField,
    #[error("could not serialize the projected event")]
    Projection,
}

#[derive(Default)]
struct SkipCounts {
    filtered: u64,
    invalid_json_or_type: u64,
    missing_fields: u64,
    invalid_fields: u64,
    projection_errors: u64,
    oversized: u64,
    partial_lines: u64,
    checkpoint_replays: u64,
    truncation_rewinds: u64,
    possible_archive_gaps: u64,
}

impl SkipCounts {
    fn discarded(&self) -> u64 {
        self.invalid_json_or_type
            + self.missing_fields
            + self.invalid_fields
            + self.projection_errors
            + self.oversized
            + self.partial_lines
    }

    fn record(&mut self, reason: RecordSkip) {
        *match reason {
            RecordSkip::Filtered => &mut self.filtered,
            RecordSkip::InvalidRecord => &mut self.invalid_json_or_type,
            RecordSkip::MissingField => &mut self.missing_fields,
            RecordSkip::InvalidField => &mut self.invalid_fields,
            RecordSkip::Projection => &mut self.projection_errors,
        } += 1;
    }

    fn report(&self, path: &Path) {
        tracing::info!(
            path = %path.display(),
            filtered = self.filtered,
            invalid_json_or_type = self.invalid_json_or_type,
            missing_fields = self.missing_fields,
            invalid_fields = self.invalid_fields,
            projection_errors = self.projection_errors,
            oversized = self.oversized,
            partial_lines = self.partial_lines,
            checkpoint_replays = self.checkpoint_replays,
            truncation_rewinds = self.truncation_rewinds,
            possible_archive_gaps = self.possible_archive_gaps,
            "Export input skips"
        );
    }
}

#[derive(Debug, Error)]
pub(crate) enum CollectError {
    #[error("could not read the event export")]
    Export(#[from] io::Error),
    #[error("could not access the export checkpoint: {0}")]
    Checkpoint(#[source] io::Error),
    #[error(transparent)]
    Send(#[from] SendError<BatchError>),
}

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    queue: &DeliveryQueue<P>,
    ready: &Notify,
    source: Source,
    batch_namespace: Uuid,
    select: fn(&[u8]) -> Result<Vec<u8>, RecordSkip>,
    report_interval: Duration,
) -> Result<(), CollectError> {
    let checkpoint = queue
        .spool
        .export_checkpoint()
        .await
        .map_err(CollectError::Checkpoint)?;
    let (resume, checkpoint_replays) = match checkpoint {
        CheckpointLoad::Saved(checkpoint) => {
            let resume = checkpoint.position_for(path);
            (resume, u64::from(resume.is_none()))
        }
        CheckpointLoad::Corrupt => (None, 1),
        CheckpointLoad::Missing => (None, 0),
    };
    let mut export = Export {
        resume,
        skips: SkipCounts {
            checkpoint_replays,
            ..SkipCounts::default()
        },
        ..Export::default()
    };
    let mut saved = resume;
    let mut buffer = Vec::new();
    let mut payload = Vec::new();
    let mut events = 0;
    let mut reported_ready = false;
    let mut last_report = Instant::now();
    let take_batch = |payload: &mut Vec<u8>| ExportBatch {
        source,
        namespace: batch_namespace,
        payload: std::mem::take(payload),
    };

    loop {
        queue
            .discarded_export_records
            .store(export.skips.discarded(), Ordering::Relaxed);
        if last_report.elapsed() >= report_interval {
            export.skips.report(path);
            last_report = Instant::now();
        }
        let previous = export.complete;
        let line = export.read_line(path, &mut buffer).await?;
        if !reported_ready && export.file.is_some() {
            ready.notify_one();
            reported_ready = true;
        }
        match line {
            ReadLine::Complete => {
                let record = select(&buffer);
                buffer.clear();
                let record = match record {
                    Ok(record) => record,
                    Err(reason) => {
                        export.skips.record(reason);
                        continue;
                    }
                };
                if record.len() >= MAX_PAYLOAD_BYTES {
                    export.skips.oversized += 1;
                    continue;
                }
                if events == MAX_BATCH_EVENTS
                    || payload.len() + record.len() + 1 > MAX_PAYLOAD_BYTES
                {
                    save_position(
                        queue,
                        path,
                        previous,
                        &mut saved,
                        Some(take_batch(&mut payload)),
                    )
                    .await?;
                    events = 0;
                }
                payload.extend_from_slice(&record);
                payload.push(b'\n');
                events += 1;
            }
            ReadLine::Oversized => export.skips.oversized += 1,
            ReadLine::Pending => {
                let batch = (events > 0).then(|| take_batch(&mut payload));
                save_position(queue, path, export.complete, &mut saved, batch).await?;
                events = 0;
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
    }
}

async fn save_position<P: Publisher>(
    queue: &DeliveryQueue<P>,
    path: &Path,
    complete: Option<Position>,
    saved: &mut Option<Position>,
    batch: Option<ExportBatch>,
) -> Result<(), CollectError> {
    if let Some(position) = complete.filter(|position| batch.is_some() || Some(*position) != *saved)
    {
        let checkpoint = Checkpoint {
            path: path.as_os_str().to_owned(),
            position,
        };
        if let Some(batch) = batch {
            queue.write(batch, Some(checkpoint)).await?;
        } else {
            queue
                .spool
                .save_export_checkpoint(checkpoint)
                .await
                .map_err(CollectError::Checkpoint)?;
        }
        *saved = Some(position);
    }
    Ok(())
}

#[derive(Deserialize, Serialize)]
pub(crate) struct Checkpoint {
    path: OsString,
    position: Position,
}

pub(super) enum CheckpointLoad {
    Saved(Checkpoint),
    Missing,
    Corrupt,
}

#[cfg(test)]
impl CheckpointLoad {
    fn into_saved(self) -> Option<Checkpoint> {
        match self {
            Self::Saved(checkpoint) => Some(checkpoint),
            Self::Missing | Self::Corrupt => None,
        }
    }
}

impl Checkpoint {
    fn position_for(self, path: &Path) -> Option<Position> {
        if self.path == path.as_os_str() {
            return Some(self.position);
        }
        tracing::warn!(
            previous_path = %Path::new(&self.path).display(),
            path = %path.display(),
            "Export path changed; replaying retained files"
        );
        None
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
struct Position {
    identity: FileIdentity,
    offset: u64,
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
struct FileIdentity {
    device: u64,
    inode: u64,
    created: Option<SystemTime>,
}

impl FileIdentity {
    fn from_metadata(metadata: &Metadata) -> Self {
        Self {
            device: metadata.dev(),
            inode: metadata.ino(),
            created: metadata.created().ok(),
        }
    }

    fn matches(self, metadata: &Metadata) -> bool {
        // An inode can be reused once the previous file is no longer open. Without
        // creation time, replay from the oldest retained file to avoid skipping data.
        self.created.is_some() && self == Self::from_metadata(metadata)
    }
}

struct ExportBatch {
    source: Source,
    namespace: Uuid,
    payload: Vec<u8>,
}

impl TryFrom<ExportBatch> for Batch {
    type Error = BatchError;

    fn try_from(events: ExportBatch) -> Result<Self, Self::Error> {
        let id = Uuid::new_v5(&events.namespace, &events.payload);
        Self::new(events.source, id, events.payload)
    }
}

enum ReadLine {
    Complete,
    Oversized,
    Pending,
}

#[derive(Default)]
struct Export {
    file: Option<OpenExport>,
    oversized: bool,
    resume: Option<Position>,
    complete: Option<Position>,
    skips: SkipCounts,
}

struct OpenExport {
    reader: BufReader<File>,
    identity: FileIdentity,
    offset: u64,
    rotation: Option<Rotation>,
}

// Both exporters use lumberjack's timestamp between the file stem and extension.
const ROTATION_FORMAT: &[u8; 23] = b"0000-00-00T00-00-00.000";
type Rotation = [u8; ROTATION_FORMAT.len()];

fn rotation(active: &Path, candidate: &Path) -> Option<Rotation> {
    let name = active.file_name()?.as_encoded_bytes();
    let extension_offset = name
        .iter()
        .rposition(|&byte| byte == b'.')
        .unwrap_or(name.len());
    let (stem, extension) = name.split_at(extension_offset);
    let stamp = candidate
        .file_name()?
        .as_encoded_bytes()
        .strip_suffix(extension)?
        .strip_prefix(stem)?
        .strip_prefix(b"-")?;
    let stamp = Rotation::try_from(stamp).ok()?;
    stamp
        .iter()
        .zip(ROTATION_FORMAT)
        .all(|(&actual, &expected)| {
            if expected == b'0' {
                actual.is_ascii_digit()
            } else {
                actual == expected
            }
        })
        .then_some(stamp)
}

async fn file_metadata(path: &Path) -> io::Result<Option<Metadata>> {
    match fs::metadata(path).await {
        Ok(metadata) => Ok(Some(metadata)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

async fn archives(active: &Path) -> io::Result<Vec<(Rotation, PathBuf, Metadata)>> {
    let directory = active
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let mut entries = match fs::read_dir(directory).await {
        Ok(entries) => entries,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => return Err(error),
    };
    let mut archives = Vec::new();
    while let Some(entry) = entries.next_entry().await? {
        let path = entry.path();
        let Some(stamp) = rotation(active, &path) else {
            continue;
        };
        match entry.metadata().await {
            Ok(metadata) if metadata.is_file() => archives.push((stamp, path, metadata)),
            Ok(_) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    archives.sort_unstable_by_key(|(stamp, _, _)| *stamp);
    Ok(archives)
}

impl OpenExport {
    async fn open(
        path: &Path,
        expected: &Metadata,
        rotation: Option<Rotation>,
    ) -> io::Result<Option<Self>> {
        if !expected.is_file() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "expected a regular export file",
            ));
        }
        let file = match File::open(path).await {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let metadata = file.metadata().await?;
        if !metadata.is_file() || !same_file(&metadata, expected) {
            return Ok(None);
        }
        Ok(Some(Self {
            reader: BufReader::new(file),
            identity: FileIdentity::from_metadata(&metadata),
            offset: 0,
            rotation,
        }))
    }

    async fn start(active: &Path, resume: Option<Position>) -> io::Result<Option<(Self, bool)>> {
        let expected = file_metadata(active).await?;
        let archives = archives(active).await?;
        let current = file_metadata(active).await?;
        if !same_active(current.as_ref(), expected.as_ref()) {
            return Ok(None);
        }

        let candidates = archives
            .iter()
            .map(|(stamp, path, metadata)| (Some(*stamp), path.as_path(), metadata))
            .chain(current.as_ref().map(|metadata| (None, active, metadata)));
        let replay_reason = if let Some(position) = resume {
            if let Some((stamp, path, metadata)) = candidates
                .clone()
                .find(|(_, _, metadata)| position.identity.matches(metadata))
            {
                if position.offset > metadata.len() {
                    Some("checkpoint_offset_past_end")
                } else {
                    let Some(mut file) = Self::open(path, metadata, stamp).await? else {
                        return Ok(None);
                    };
                    file.reader.seek(SeekFrom::Start(position.offset)).await?;
                    file.offset = position.offset;
                    return Ok(Some((file, false)));
                }
            } else if position.identity.created.is_none() {
                Some("creation_time_unavailable")
            } else {
                Some("checkpoint_file_missing")
            }
        } else {
            None
        };

        // On first start or after losing the checkpoint file, recover every retained line.
        for (stamp, path, metadata) in candidates {
            if let Some(file) = Self::open(path, metadata, stamp).await? {
                if let Some(reason) = replay_reason {
                    tracing::warn!(
                        path = %active.display(),
                        first_file = %path.display(),
                        reason,
                        data_gap_possible = reason == "checkpoint_file_missing",
                        "Export checkpoint could not be used; replaying retained files"
                    );
                }
                return Ok(Some((file, replay_reason.is_some())));
            }
        }
        Ok(None)
    }

    async fn successor(
        &self,
        active: &Path,
        active_metadata: Option<&Metadata>,
        previous: &Metadata,
    ) -> io::Result<Option<Self>> {
        let archives = archives(active).await?;
        let lower_bound = archives
            .iter()
            .find(|(_, _, metadata)| same_file(metadata, previous))
            .map(|(stamp, _, _)| *stamp)
            .or(self.rotation);

        // If another rotation changed the directory during the scan, re-scan before
        // choosing a successor. Keep the old descriptor open until a successor is open.
        let current = file_metadata(active).await?;
        if !same_active(current.as_ref(), active_metadata) {
            return Ok(None);
        }

        for (stamp, path, metadata) in archives {
            let follows_previous = if let Some(lower_bound) = lower_bound {
                stamp > lower_bound
            } else {
                // The exporter can remove the previous archive while we still hold it
                // open. Its last write separates retained successors from older files.
                !same_file(&metadata, previous) && metadata.modified()? >= previous.modified()?
            };
            if follows_previous
                && let Some(next) = Self::open(&path, &metadata, Some(stamp)).await?
            {
                return Ok(Some(next));
            }
        }
        if let Some(current) = current {
            Self::open(active, &current, None).await
        } else {
            Ok(None)
        }
    }
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    FileIdentity::from_metadata(left) == FileIdentity::from_metadata(right)
}

fn same_active(left: Option<&Metadata>, right: Option<&Metadata>) -> bool {
    left.map(FileIdentity::from_metadata) == right.map(FileIdentity::from_metadata)
}

impl Export {
    async fn read_line(&mut self, path: &Path, line: &mut Vec<u8>) -> io::Result<ReadLine> {
        loop {
            let file = if let Some(file) = &mut self.file {
                file
            } else {
                let Some((file, replayed)) = OpenExport::start(path, self.resume).await? else {
                    return Ok(ReadLine::Pending);
                };
                self.skips.checkpoint_replays += u64::from(replayed);
                self.file.insert(file)
            };

            let bytes = file.reader.fill_buf().await?;
            if bytes.is_empty() {
                let metadata = file_metadata(path).await?;
                if let Some(metadata) = metadata
                    .as_ref()
                    .filter(|metadata| FileIdentity::from_metadata(metadata) == file.identity)
                {
                    if metadata.len() >= file.offset {
                        return Ok(ReadLine::Pending);
                    }
                    file.reader.seek(SeekFrom::Start(0)).await?;
                    file.offset = 0;
                    // Truncation keeps the file identity. Let the collector checkpoint the
                    // rewind before reading any lines from the rewritten file.
                    self.complete = Some(Position {
                        identity: file.identity,
                        offset: 0,
                    });
                    self.discard_partial(line);
                    self.skips.truncation_rewinds += 1;
                    return Ok(ReadLine::Pending);
                }
                let previous = file.reader.get_ref().metadata().await?;
                if previous.len() > file.offset {
                    continue;
                }
                let Some(next) = file.successor(path, metadata.as_ref(), &previous).await? else {
                    return Ok(ReadLine::Pending);
                };
                self.file = Some(next);
                // The descriptor lets us finish the unlinked file. Intermediate
                // archives may have disappeared too, so the event count is unknown.
                self.skips.possible_archive_gaps += u64::from(previous.nlink() == 0);
                self.discard_partial(line);
                continue;
            }

            let newline = bytes.iter().position(|&byte| byte == b'\n');
            // The newline position is in this buffer, so length is at most bytes.len().
            let length = newline.unwrap_or(bytes.len());
            if line.len() + length > MAX_PAYLOAD_BYTES {
                line.clear();
                self.oversized = true;
            }
            if !self.oversized {
                line.extend_from_slice(&bytes[..length]);
            }
            let consumed = length + usize::from(newline.is_some());
            file.reader.consume(consumed);
            file.offset += consumed as u64;

            if newline.is_some() {
                self.complete = Some(Position {
                    identity: file.identity,
                    offset: file.offset,
                });
                return Ok(if std::mem::take(&mut self.oversized) {
                    ReadLine::Oversized
                } else {
                    ReadLine::Complete
                });
            }
        }
    }

    fn discard_partial(&mut self, line: &mut Vec<u8>) {
        if !line.is_empty() || self.oversized {
            self.skips.partial_lines += 1;
            self.skips.oversized += u64::from(self.oversized);
        }
        line.clear();
        self.oversized = false;
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::future::{Future, ready};

    use tokio::io::AsyncWriteExt;

    use super::*;
    use crate::ingest::delivery::Receipt;
    use crate::ingest::spool::{Spool, TEST_SPOOL_LIMIT_BYTES};

    // Use one queued file so the collector has to wait before persisting the next batch.
    const SINGLE_BATCH_QUEUE_FILES: usize = 1;
    // Bound the fixture's wait for the disk checkpoint, in seconds.
    const CHECKPOINT_TIMEOUT: Duration = Duration::from_secs(5);

    struct PublisherStub;

    impl Publisher for PublisherStub {
        type Error = Infallible;

        fn publish(
            &self,
            batch: Batch,
        ) -> impl Future<Output = Result<Receipt, Self::Error>> + Send {
            ready(Ok(Receipt {
                batch_id: batch.id,
                duplicate: false,
            }))
        }
    }

    async fn open_queue(directory: &Path) -> io::Result<DeliveryQueue<PublisherStub>> {
        let spool = Spool::open(
            directory.to_owned(),
            "spool".into(),
            TEST_SPOOL_LIMIT_BYTES,
            SINGLE_BATCH_QUEUE_FILES,
            "test".into(),
        )
        .await?;
        Ok(DeliveryQueue::new(PublisherStub, spool))
    }

    fn select_all(line: &[u8]) -> Result<Vec<u8>, RecordSkip> {
        if line.is_empty() {
            return Err(RecordSkip::Filtered);
        }
        Ok(line.to_vec())
    }

    async fn collect_until_checkpoint(
        path: &Path,
        queue: &DeliveryQueue<PublisherStub>,
    ) -> Result<Checkpoint, Box<dyn std::error::Error>> {
        let ready = Notify::new();
        let checkpoint = async {
            loop {
                if let CheckpointLoad::Saved(checkpoint) = queue.spool.export_checkpoint().await? {
                    return Ok::<_, io::Error>(checkpoint);
                }
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            result = collect(path, queue, &ready, Source::Tetragon, Uuid::from_u128(1), select_all, CHECKPOINT_TIMEOUT) => {
                result?;
                Err(io::Error::other("export collector stopped").into())
            }
            result = tokio::time::timeout(CHECKPOINT_TIMEOUT, checkpoint) => Ok(result??),
        }
    }

    #[test]
    fn test_preserves_tetragon_batch_source_id_and_payload()
    -> Result<(), Box<dyn std::error::Error>> {
        let namespace = Uuid::from_u128(0x84de_b5a9_0620_47f6_85f1_48a9_b049_ca25);
        let payload = serde_json::to_vec(
            &serde_json::json!({"process_exec":{"process":{"pod":{"namespace":"default","name":"app"}}}}),
        )?;
        let batch = Batch::try_from(ExportBatch {
            source: Source::Tetragon,
            namespace,
            payload: payload.clone(),
        })?;
        assert!(matches!(batch.source, Source::Tetragon));
        assert_eq!(batch.id, Uuid::new_v5(&namespace, &payload));
        assert_eq!(batch.payload, payload);
        Ok(())
    }

    #[tokio::test]
    async fn test_follows_partial_lines_and_renamed_exports() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("tetragon.log");
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));

        let mut rng = fastrand::Rng::with_seed(1);
        let first = format!("event-{:x}", rng.u64(..));
        let last = format!("event-{:x}", rng.u64(..));
        let next = format!("event-{:x}", rng.u64(..));
        let mut writer = File::create(&path).await?;
        writer.write_all(first.as_bytes()).await?;
        writer.flush().await?;
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));

        let suffix = format!(" line\n{last}\n");
        writer.write_all(suffix.as_bytes()).await?;
        writer.flush().await?;
        fs::rename(&path, dir.path().join("tetragon-rotated.log")).await?;
        fs::write(&path, format!("{next}\n")).await?;

        for expected in [format!("{first} line"), last, next] {
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, expected.as_bytes());
            line.clear();
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_reads_retained_rotations_in_order() -> io::Result<()> {
        for (name, first, second, third) in [
            (
                "tetragon.log",
                "tetragon-2026-12-19T05-19-01.000.log",
                "tetragon-2026-12-19T05-19-02.000.log",
                "tetragon-2026-12-19T05-19-03.000.log",
            ),
            (
                "events",
                "events-2026-12-19T05-19-01.000",
                "events-2026-12-19T05-19-02.000",
                "events-2026-12-19T05-19-03.000",
            ),
        ] {
            let dir = tempfile::tempdir()?;
            let path = dir.path().join(name);
            fs::write(&path, b"start\ntail\n").await?;
            let mut export = Export::default();
            let mut line = Vec::new();
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, b"start");

            fs::write(dir.path().join(first), b"older archive\n").await?;
            fs::rename(&path, dir.path().join(second)).await?;
            fs::write(dir.path().join(third), b"intermediate\npartial").await?;
            fs::write(&path, b"current\n").await?;
            fs::write(dir.path().join(format!("{third}.gz")), b"ignored\n").await?;

            for expected in [b"tail".as_slice(), b"intermediate", b"current"] {
                line.clear();
                assert!(matches!(
                    export.read_line(&path, &mut line).await?,
                    ReadLine::Complete
                ));
                assert_eq!(line, expected);
            }

            line.clear();
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Pending
            ));
            assert_eq!(export.skips.partial_lines, 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_resumes_after_queue_backpressure_and_rotation_during_restart()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("events.log");
        let first_archive = dir.path().join("events-2026-12-19T05-19-01.000.log");
        let second_archive = dir.path().join("events-2026-12-19T05-19-02.000.log");
        let queued = "queued\n".repeat(MAX_BATCH_EVENTS);
        fs::write(&path, format!("{queued}uncommitted\n")).await?;

        let queue = open_queue(dir.path()).await?;
        let checkpoint = collect_until_checkpoint(&path, &queue).await?;
        assert_eq!(checkpoint.position.offset, queued.len() as u64);
        let batch = queue
            .spool
            .front()
            .await?
            .ok_or_else(|| io::Error::other("expected queued export batch"))?;
        assert_eq!(batch.payload, queued.as_bytes());
        drop(queue);

        fs::rename(&path, &first_archive).await?;
        fs::write(&second_archive, b"later archive\n").await?;
        let queue = open_queue(dir.path()).await?;
        assert_eq!(
            queue.spool.front().await?.map(|batch| batch.id),
            Some(batch.id)
        );
        let saved = queue
            .spool
            .export_checkpoint()
            .await?
            .into_saved()
            .ok_or_else(|| io::Error::other("expected persisted export checkpoint"))?;
        assert!(saved.position == checkpoint.position);
        let mut export = Export {
            resume: Some(saved.position),
            ..Export::default()
        };
        let mut line = Vec::new();
        if saved.position.identity.created.is_none() {
            // Filesystems without creation times replay the archive from its start.
            for _ in 0..MAX_BATCH_EVENTS {
                assert!(matches!(
                    export.read_line(&path, &mut line).await?,
                    ReadLine::Complete
                ));
                assert_eq!(line, b"queued");
                line.clear();
            }
        }
        for expected in [b"uncommitted".as_slice(), b"later archive"] {
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, expected);
            line.clear();
        }
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));

        fs::write(&path, b"active\n").await?;
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, b"active");
        Ok(())
    }

    #[tokio::test]
    async fn test_replays_oldest_retained_export_when_checkpoint_identity_is_unusable()
    -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let active = dir.path().join("tetragon.log");
        let missing = dir.path().join("tetragon-2026-12-19T05-19-01.000.log");
        let retained = dir.path().join("tetragon-2026-12-19T05-19-02.000.log");
        let first_line = b"already read\n";
        fs::write(&missing, first_line).await?;
        fs::write(&retained, first_line).await?;
        fs::write(&active, b"active\n").await?;

        let mut missing_identity = FileIdentity::from_metadata(&fs::metadata(&missing).await?);
        missing_identity.created = missing_identity.created.or(Some(SystemTime::UNIX_EPOCH));
        fs::remove_file(&missing).await?;
        let mut no_creation_time = FileIdentity::from_metadata(&fs::metadata(&retained).await?);
        no_creation_time.created = None;

        for identity in [missing_identity, no_creation_time] {
            let mut export = Export {
                resume: Some(Position {
                    identity,
                    offset: first_line.len() as u64,
                }),
                ..Export::default()
            };
            let mut line = Vec::new();
            assert!(matches!(
                export.read_line(&active, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, b"already read");
            assert_eq!(export.skips.checkpoint_replays, 1);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_collects_from_start_after_corrupt_checkpoint_or_changed_path()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let active = dir.path().join("tetragon.log");
        let contents = b"retained line\n";
        fs::write(&active, contents).await?;
        let queue = open_queue(dir.path()).await?;
        let checkpoint_file = dir.path().join("spool/export-checkpoint");
        fs::write(&checkpoint_file, b"{").await?;
        assert!(matches!(
            queue.spool.export_checkpoint().await?,
            CheckpointLoad::Corrupt
        ));
        let recovered = collect_until_checkpoint(&active, &queue).await?;
        assert_eq!(recovered.position.offset, contents.len() as u64);
        queue
            .spool
            .acknowledge(
                queue
                    .spool
                    .front()
                    .await?
                    .ok_or("expected batch after replay")?
                    .id,
            )
            .await?;

        let moved = dir.path().join("new-export.log");
        fs::rename(&active, &moved).await?;
        let mut export = Export {
            resume: recovered.position_for(&moved),
            ..Export::default()
        };
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&moved, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, b"retained line");
        Ok(())
    }

    #[tokio::test]
    async fn test_resumes_after_batch_is_written_but_checkpoint_commit_fails()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("events.log");
        let checkpoint_path = dir.path().join("spool/export-checkpoint");
        fs::write(&path, b"").await?;
        let queue = open_queue(dir.path()).await?;
        let ready = Notify::new();
        let namespace = Uuid::from_u128(1);
        let first = b"before restart\n";
        let fail_checkpoint = async {
            ready.notified().await;
            fs::create_dir(&checkpoint_path).await?;
            fs::write(&path, first).await
        };
        let (result, injected) = tokio::time::timeout(CHECKPOINT_TIMEOUT, async {
            tokio::join!(
                collect(
                    &path,
                    &queue,
                    &ready,
                    Source::Tetragon,
                    namespace,
                    select_all,
                    CHECKPOINT_TIMEOUT
                ),
                fail_checkpoint
            )
        })
        .await?;
        injected?;
        assert!(result.is_err());
        drop(queue);

        fs::remove_dir(&checkpoint_path).await?;
        fs::OpenOptions::new()
            .append(true)
            .open(&path)
            .await?
            .write_all(b"after restart\n")
            .await?;
        let queue = open_queue(dir.path()).await?;
        let checkpoint = queue
            .spool
            .export_checkpoint()
            .await?
            .into_saved()
            .ok_or_else(|| io::Error::other("expected the recovered export checkpoint"))?;
        assert_eq!(checkpoint.position.offset, first.len() as u64);
        assert!(
            queue
                .flush(Uuid::new_v5(&namespace, first))
                .await?
                .is_some()
        );
        if checkpoint.position.identity.created.is_none() {
            // Without creation time an export is deliberately replayed from the beginning.
            return Ok(());
        }
        let next_batch = async {
            loop {
                if let Some(batch) = queue.spool.front().await? {
                    return Ok::<_, io::Error>(batch);
                }
                tokio::task::yield_now().await;
            }
        };
        let batch = tokio::select! {
            result = collect(&path, &queue, &ready, Source::Tetragon, namespace, select_all, CHECKPOINT_TIMEOUT) => {
                result?;
                return Err(io::Error::other("export collector stopped").into());
            }
            result = tokio::time::timeout(CHECKPOINT_TIMEOUT, next_batch) => result??,
        };
        assert_eq!(batch.payload, b"after restart\n");
        Ok(())
    }

    #[tokio::test]
    async fn test_reads_retained_successor_after_open_archive_is_removed() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("events.log");
        let old = dir.path().join("events-2026-12-19T05-19-01.000.log");
        let successor = dir.path().join("events-2026-12-19T05-19-03.000.log");
        let old_time = std::time::SystemTime::UNIX_EPOCH;
        let current_time = old_time + Duration::from_secs(1);
        let next_time = current_time + Duration::from_secs(1);

        fs::write(&path, b"open\n").await?;
        std::fs::File::open(&path)?
            .set_times(std::fs::FileTimes::new().set_modified(current_time))?;
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, b"open");

        for (path, content, time) in [
            (&old, b"old\n".as_slice(), old_time),
            (&successor, b"retained\n", next_time),
        ] {
            fs::write(path, content).await?;
            std::fs::File::open(path)?.set_times(std::fs::FileTimes::new().set_modified(time))?;
        }
        fs::remove_file(&path).await?;
        fs::write(&path, b"current\n").await?;
        for expected in [b"retained".as_slice(), b"current"] {
            line.clear();
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, expected);
        }
        Ok(())
    }

    #[tokio::test]
    async fn test_checkpoints_truncation_before_new_lines_and_resumes_at_start()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("events.log");
        fs::write(&path, b"old\n").await?;
        let queue = open_queue(dir.path()).await?;
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        line.clear();
        let mut saved = None;
        save_position(&queue, &path, export.complete, &mut saved, None).await?;

        fs::write(&path, b"n").await?;
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Pending
        ));
        save_position(&queue, &path, export.complete, &mut saved, None).await?;
        let checkpoint = queue
            .spool
            .export_checkpoint()
            .await?
            .into_saved()
            .ok_or_else(|| io::Error::other("expected a checkpoint after truncation"))?;
        assert_eq!(checkpoint.position.offset, 0);

        drop(export);
        let mut writer = fs::OpenOptions::new().append(true).open(&path).await?;
        writer.write_all(b"ew\nlater\n").await?;
        writer.flush().await?;
        let mut export = Export {
            resume: Some(checkpoint.position),
            ..Export::default()
        };
        line.clear();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, b"new");
        Ok(())
    }

    #[tokio::test]
    async fn test_skips_oversized_lines_and_recovers() -> io::Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("tetragon.log");
        let mut rng = fastrand::Rng::with_seed(2);
        let mut data = vec![rng.u8(b'a'..=b'z'); MAX_PAYLOAD_BYTES + 1];
        let next = format!("event-{:x}", rng.u64(..));
        data.extend_from_slice(format!("\n{next}\n").as_bytes());
        fs::write(&path, data).await?;

        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Oversized
        ));
        assert_eq!(line.as_slice(), b"");
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, next.as_bytes());
        Ok(())
    }
}
