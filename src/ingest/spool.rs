use std::collections::{HashMap, VecDeque};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crc32c::crc32c_append;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

use super::batch::{Batch, MAX_PAYLOAD_BYTES, Source};
use super::export::{Checkpoint, CheckpointLoad};

const DESTINATION: &str = "destination";
const EXPORT_CHECKPOINT: &str = "export-checkpoint";
const PENDING_EXPORT_CHECKPOINT: &str = "export-checkpoint-pending";
const TEMP_PREFIX: &str = ".spool-tmp-";
const QUARANTINE_PREFIX: &str = "quarantine-";
const FORMAT_VERSION: u8 = 1;
// One byte each for the format version and source, followed by a four-byte CRC32C.
const HEADER_BYTES: usize = 6;
// Maximum on-disk size of one batch, including its header.
pub(crate) const MAX_FILE_BYTES: u64 = (MAX_PAYLOAD_BYTES + HEADER_BYTES) as u64;
// Pending batch files allowed per input mode, independent of their byte size.
pub(crate) const DEFAULT_MAX_FILES: usize = 16_384;
// Diagnostic sample in files per input mode, bounded even if corruption recurs.
const QUARANTINE_SLOTS: u64 = 16;

#[derive(Debug, Error)]
pub(super) enum QueueBackpressure {
    #[error("configured disk queue limit reached")]
    Limit,
    #[error("existing disk queue record awaits quarantine")]
    AwaitingQuarantine,
}

// 4 MiB gives delivery and webhook tests room to queue batches without testing backpressure.
#[cfg(test)]
pub(crate) const TEST_SPOOL_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

pub(crate) struct Spool {
    state: Arc<Mutex<Queue>>,
    pub(super) space_available: Arc<Notify>,
}

pub(super) struct QueueStatus {
    pub(super) bytes: u64,
    pub(super) files: usize,
    pub(super) max_bytes: u64,
    pub(super) max_files: usize,
    pub(super) oldest_age: Option<Duration>,
    pub(super) last_acknowledged_at: Option<Timestamp>,
    pub(super) quarantined_files: usize,
    pub(super) quarantined_total: u64,
}

impl Spool {
    pub(crate) fn check_configuration(
        root: &Path,
        agent_id: Uuid,
        source: &str,
        max_bytes: u64,
        max_files: usize,
    ) -> io::Result<()> {
        Self::validate_limits(max_bytes, max_files)?;
        let root: PathBuf = root.components().collect();
        let agent = root.join(agent_id.to_string());
        let queue = agent.join(source);
        // A fresh install can leave these directories for the collector to create.
        for (path, private) in [(&root, false), (&agent, true), (&queue, true)] {
            match fs::symlink_metadata(path) {
                Ok(metadata) => validate_directory(&metadata, private)?,
                Err(error) if error.kind() == ErrorKind::NotFound => break,
                Err(error) => return Err(error),
            }
        }
        Ok(())
    }

    fn validate_limits(max_bytes: u64, max_files: usize) -> io::Result<()> {
        if max_bytes < MAX_FILE_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "disk queue limit must fit one maximum-size batch",
            ));
        }
        if max_files == 0 {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "disk queue limit must allow at least one file",
            ));
        }
        Ok(())
    }

    pub(crate) async fn open(
        root: PathBuf,
        relative_path: PathBuf,
        max_bytes: u64,
        max_files: usize,
        destination: String,
    ) -> io::Result<Self> {
        let state = tokio::task::spawn_blocking(move || {
            // Strip a trailing separator so symlink_metadata checks the root itself.
            let mut path: PathBuf = root.components().collect();
            prepare_directory(&path, false)?;
            if let Some(parent) = relative_path.parent() {
                for component in parent.components() {
                    path.push(component);
                    prepare_directory(&path, true)?;
                }
            }
            Queue::open(
                path.join(relative_path.file_name().ok_or_else(|| {
                    io::Error::new(ErrorKind::InvalidInput, "missing disk queue name")
                })?),
                max_bytes,
                max_files,
                &destination,
            )
        })
        .await
        .map_err(io::Error::other)??;
        Ok(Self {
            space_available: Arc::clone(&state.space_available),
            state: Arc::new(Mutex::new(state)),
        })
    }

    pub(super) async fn append(
        &self,
        batch: Arc<Batch>,
        checkpoint: Option<Arc<Checkpoint>>,
    ) -> io::Result<()> {
        self.on_disk(move |queue| queue.append(&batch, checkpoint.as_deref()))
            .await
    }

    pub(super) async fn front(&self) -> io::Result<Option<Batch>> {
        self.on_disk(Queue::front).await
    }

    pub(super) async fn acknowledge(&self, id: Uuid) -> io::Result<()> {
        self.on_disk(move |queue| queue.acknowledge(id)).await
    }

    pub(super) async fn quarantine(&self, id: Uuid, reason: String) -> io::Result<()> {
        self.on_disk(move |queue| {
            let entry = queue.head(id)?;
            queue.quarantine(entry, &reason)
        })
        .await
    }

    pub(super) async fn status(&self) -> io::Result<QueueStatus> {
        self.on_disk(|queue| Ok(queue.status())).await
    }

    pub(super) async fn export_checkpoint(&self) -> io::Result<CheckpointLoad> {
        self.on_disk(|queue| {
            let path = queue.path.join(EXPORT_CHECKPOINT);
            reject_non_regular_file(&path)?;
            match fs::read(path) {
                Ok(bytes) => match serde_json::from_slice(&bytes) {
                    Ok(checkpoint) => Ok(CheckpointLoad::Saved(checkpoint)),
                    Err(error) => {
                        tracing::warn!(%error, "Invalid export checkpoint; replaying retained files");
                        Ok(CheckpointLoad::Corrupt)
                    }
                },
                Err(error) if error.kind() == ErrorKind::NotFound => Ok(CheckpointLoad::Missing),
                Err(error) => Err(error),
            }
        })
        .await
    }

    pub(super) async fn save_export_checkpoint(&self, checkpoint: Checkpoint) -> io::Result<()> {
        self.on_disk(move |queue| {
            queue.finish_export_checkpoint()?;
            let bytes = serde_json::to_vec(&checkpoint)?;
            synced_temp_file(&queue.path, &[&bytes])?
                .persist(queue.path.join(EXPORT_CHECKPOINT))
                .map_err(|error| error.error)?;
            queue.directory_dirty = true;
            queue.sync_directory()
        })
        .await
    }

    async fn on_disk<T: Send + 'static>(
        &self,
        operation: impl FnOnce(&mut Queue) -> io::Result<T> + Send + 'static,
    ) -> io::Result<T> {
        let mut queue = Arc::clone(&self.state).lock_owned().await;
        tokio::task::spawn_blocking(move || operation(&mut queue))
            .await
            .map_err(io::Error::other)?
    }
}

#[derive(Deserialize, Serialize)]
struct PendingCheckpoint<C> {
    batch_id: Uuid,
    // Flattening lets the staged file become the current checkpoint by rename alone.
    #[serde(flatten)]
    checkpoint: C,
}

#[derive(Clone, Copy)]
struct Entry {
    id: Uuid,
    number: u64,
    bytes: u64,
}

impl Entry {
    fn path(self, directory: &Path) -> PathBuf {
        directory.join(format!("{:020}-{}.batch", self.number, self.id))
    }

    fn quarantine_path(self, directory: &Path) -> PathBuf {
        quarantine_path(directory, self.number % QUARANTINE_SLOTS)
    }

    fn read(self, directory: &Path) -> io::Result<Batch> {
        if !(HEADER_BYTES as u64 + 1..=MAX_FILE_BYTES).contains(&self.bytes) {
            return Err(invalid("invalid disk queue record size"));
        }
        let mut file = File::open(self.path(directory))?;
        let mut header = [0; HEADER_BYTES];
        file.read_exact(&mut header).map_err(|error| {
            if error.kind() == ErrorKind::UnexpectedEof {
                invalid("truncated disk queue record header")
            } else {
                error
            }
        })?;
        let source = match (header[0], header[1]) {
            (FORMAT_VERSION, 1) => Source::KubernetesAudit,
            (FORMAT_VERSION, 2) => Source::Tetragon,
            (FORMAT_VERSION, 3) => Source::DeploymentChange,
            (FORMAT_VERSION, 4) => Source::Hubble,
            (FORMAT_VERSION, 5) => Source::ImageObservation,
            (FORMAT_VERSION, 6) => Source::PodSecurity,
            _ => return Err(invalid("unknown disk queue record format")),
        };
        let mut payload = Vec::new();
        file.take(MAX_PAYLOAD_BYTES as u64 + 1)
            .read_to_end(&mut payload)?;
        if (payload.len() + HEADER_BYTES) as u64 != self.bytes
            || checksum(self.id, &header[..2], &payload).to_le_bytes() != header[2..]
        {
            return Err(invalid(
                "disk queue record failed its checksum or length check",
            ));
        }
        Batch::new(source, self.id, payload)
            .map_err(|error| io::Error::new(ErrorKind::InvalidData, error))
    }
}

fn quarantine_path(directory: &Path, slot: u64) -> PathBuf {
    directory.join(format!("{QUARANTINE_PREFIX}{slot}"))
}

struct Queue {
    path: PathBuf,
    directory: File,
    _lock: File,
    entries: VecDeque<Entry>,
    by_id: HashMap<Uuid, Entry>,
    bytes_used: u64,
    max_bytes: u64,
    max_files: usize,
    next_number: u64,
    directory_dirty: bool,
    pending_export: Option<Uuid>,
    last_acknowledged_at: Option<Timestamp>,
    quarantined_total: u64,
    space_available: Arc<Notify>,
}

impl Queue {
    fn open(
        path: PathBuf,
        max_bytes: u64,
        max_files: usize,
        destination: &str,
    ) -> io::Result<Self> {
        Spool::validate_limits(max_bytes, max_files)?;
        prepare_directory(&path, true)?;
        let lock_path = path.join(".lock");
        reject_non_regular_file(&lock_path)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(lock_path)?;
        lock.try_lock().map_err(io::Error::from)?;

        let directory = File::open(&path)?;
        for parent in path
            .ancestors()
            .skip(1)
            .take_while(|parent| !parent.as_os_str().is_empty())
        {
            File::open(parent)?.sync_all()?;
        }
        if path.is_relative() {
            File::open(".")?.sync_all()?;
        }
        let entries = load_entries(&path)?;
        let destination_path = path.join(DESTINATION);
        reject_non_regular_file(&destination_path)?;
        match fs::read(&destination_path) {
            Ok(bound) if bound != destination.as_bytes() => {
                return Err(invalid(
                    "disk queue belongs to a different ingest destination",
                ));
            }
            Ok(_) => {}
            Err(error) if error.kind() == ErrorKind::NotFound && entries.is_empty() => {
                write_file(&path, &destination_path, &[destination.as_bytes()])?;
            }
            Err(error) if error.kind() == ErrorKind::NotFound => {
                return Err(invalid("disk queue destination metadata is missing"));
            }
            Err(error) => return Err(error),
        }
        directory.sync_all()?;

        let next_number = entries
            .back()
            .map_or(Some(1), |entry| entry.number.checked_add(1))
            .ok_or_else(|| invalid("disk queue sequence exhausted"))?;
        let bytes_used = entries.iter().try_fold(0_u64, |total, entry| {
            total
                .checked_add(entry.bytes)
                .ok_or_else(|| invalid("disk queue size exceeds supported range"))
        })?;
        let by_id: HashMap<_, _> = entries.iter().map(|entry| (entry.id, *entry)).collect();
        if by_id.len() != entries.len() {
            return Err(invalid("duplicate UUIDs in disk queue"));
        }

        let pending_path = path.join(PENDING_EXPORT_CHECKPOINT);
        reject_non_regular_file(&pending_path)?;
        let pending_export = match fs::read(pending_path) {
            Ok(bytes) => {
                let pending: PendingCheckpoint<Checkpoint> = serde_json::from_slice(&bytes)?;
                Some(pending.batch_id)
            }
            Err(error) if error.kind() == ErrorKind::NotFound => None,
            Err(error) => return Err(error),
        };
        let mut queue = Self {
            path,
            directory,
            _lock: lock,
            entries,
            by_id,
            bytes_used,
            max_bytes,
            max_files,
            next_number,
            directory_dirty: false,
            pending_export,
            last_acknowledged_at: None,
            quarantined_total: 0,
            space_available: Arc::new(Notify::new()),
        };
        queue.finish_export_checkpoint()?;
        tracing::info!(
            bytes = bytes_used,
            limit_bytes = max_bytes,
            batches = queue.entries.len(),
            limit_files = max_files,
            "Opened disk queue"
        );
        Ok(queue)
    }

    fn append(&mut self, batch: &Batch, checkpoint: Option<&Checkpoint>) -> io::Result<()> {
        self.finish_export_checkpoint()?;
        if let Some(entry) = self.by_id.get(&batch.id) {
            let existing = entry.read(&self.path).map_err(|error| {
                if error.kind() == ErrorKind::InvalidData {
                    // Let replay quarantine the original in order before accepting its retry.
                    io::Error::new(
                        ErrorKind::StorageFull,
                        QueueBackpressure::AwaitingQuarantine,
                    )
                } else {
                    error
                }
            })?;
            if existing.source != batch.source || existing.payload != batch.payload {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    "queued batch UUID has different content",
                ));
            }
            self.stage_export_checkpoint(batch.id, checkpoint)?;
            return self.finish_export_checkpoint();
        }

        let bytes = (batch.payload.len() + HEADER_BYTES) as u64;
        if self.entries.len() >= self.max_files
            || bytes > self.max_bytes.saturating_sub(self.bytes_used)
        {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                QueueBackpressure::Limit,
            ));
        }
        let number = self.next_number;
        let next_number = number
            .checked_add(1)
            .ok_or_else(|| invalid("disk queue sequence exhausted"))?;
        let entry = Entry {
            id: batch.id,
            number,
            bytes,
        };
        let tag = match batch.source {
            Source::KubernetesAudit => 1,
            Source::Tetragon => 2,
            Source::DeploymentChange => 3,
            Source::Hubble => 4,
            Source::ImageObservation => 5,
            Source::PodSecurity => 6,
        };
        let header = [FORMAT_VERSION, tag];
        let checksum = checksum(batch.id, &header, &batch.payload).to_le_bytes();
        self.stage_export_checkpoint(batch.id, checkpoint)?;
        write_file(
            &self.path,
            &entry.path(&self.path),
            &[&header, &checksum, &batch.payload],
        )?;
        self.directory_dirty = true;
        self.entries.push_back(entry);
        self.by_id.insert(entry.id, entry);
        self.bytes_used += entry.bytes;
        self.next_number = next_number;
        self.finish_export_checkpoint()
    }

    fn stage_export_checkpoint(
        &mut self,
        batch_id: Uuid,
        checkpoint: Option<&Checkpoint>,
    ) -> io::Result<()> {
        if let Some(checkpoint) = checkpoint {
            let bytes = serde_json::to_vec(&PendingCheckpoint {
                batch_id,
                checkpoint,
            })?;
            write_file(
                &self.path,
                &self.path.join(PENDING_EXPORT_CHECKPOINT),
                &[&bytes],
            )?;
            self.pending_export = Some(batch_id);
            self.directory_dirty = true;
            self.sync_directory()?;
        }
        Ok(())
    }

    fn finish_export_checkpoint(&mut self) -> io::Result<()> {
        self.sync_directory()?;
        if let Some(batch_id) = self.pending_export {
            // Recovery uses the same ordering as enqueue: the staged position reaches disk
            // first, then the batch, then the position becomes current before delivery.
            let pending = self.path.join(PENDING_EXPORT_CHECKPOINT);
            if self.by_id.contains_key(&batch_id) {
                fs::rename(pending, self.path.join(EXPORT_CHECKPOINT))?;
            } else {
                fs::remove_file(pending)?;
            }
            self.pending_export = None;
            self.directory_dirty = true;
            self.sync_directory()?;
        }
        Ok(())
    }

    fn status(&self) -> QueueStatus {
        let oldest_age = self.entries.front().and_then(|entry| {
            fs::metadata(entry.path(&self.path))
                .ok()?
                .modified()
                .ok()?
                .elapsed()
                .ok()
        });
        let quarantined_files = (0..QUARANTINE_SLOTS)
            .filter(|&slot| quarantine_path(&self.path, slot).is_file())
            .count();
        QueueStatus {
            bytes: self.bytes_used,
            files: self.entries.len(),
            max_bytes: self.max_bytes,
            max_files: self.max_files,
            oldest_age,
            last_acknowledged_at: self.last_acknowledged_at,
            quarantined_files,
            quarantined_total: self.quarantined_total,
        }
    }

    fn front(&mut self) -> io::Result<Option<Batch>> {
        self.finish_export_checkpoint()?;
        while let Some(entry) = self.entries.front().copied() {
            match entry.read(&self.path) {
                Ok(batch) => return Ok(Some(batch)),
                Err(error) if error.kind() == ErrorKind::InvalidData => {
                    self.quarantine(entry, &error.to_string())?;
                }
                Err(error) => return Err(error),
            }
        }
        Ok(None)
    }

    fn head(&self, id: Uuid) -> io::Result<Entry> {
        self.entries
            .front()
            .filter(|entry| entry.id == id)
            .copied()
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    "disk queue head does not match batch UUID",
                )
            })
    }

    fn quarantine(&mut self, entry: Entry, reason: &str) -> io::Result<()> {
        // Move the record atomically within the same directory before advancing.
        let quarantine_path = entry.quarantine_path(&self.path);
        fs::rename(entry.path(&self.path), &quarantine_path)?;
        self.remove_front(entry);
        self.quarantined_total += 1;
        self.sync_directory()?;
        tracing::warn!(
            batch_id = %entry.id,
            quarantine_path = %quarantine_path.display(),
            spool_quarantined_batches_total = self.quarantined_total,
            reason,
            "Quarantined disk queue record"
        );
        Ok(())
    }

    fn acknowledge(&mut self, id: Uuid) -> io::Result<()> {
        let entry = self.head(id)?;
        fs::remove_file(entry.path(&self.path))?;
        self.remove_front(entry);
        self.sync_directory()?;
        self.last_acknowledged_at = Some(Timestamp::now());
        Ok(())
    }

    fn remove_front(&mut self, entry: Entry) {
        self.directory_dirty = true;
        self.entries.pop_front();
        self.by_id.remove(&entry.id);
        self.bytes_used -= entry.bytes;
        self.space_available.notify_waiters();
    }

    fn sync_directory(&mut self) -> io::Result<()> {
        if self.directory_dirty {
            self.directory.sync_all()?;
            self.directory_dirty = false;
        }
        Ok(())
    }
}

fn prepare_directory(path: &Path, private: bool) -> io::Result<()> {
    if let Err(error) = fs::symlink_metadata(path) {
        if error.kind() != ErrorKind::NotFound {
            return Err(error);
        }
        let mut builder = DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(path)?;
    }
    validate_directory(&fs::symlink_metadata(path)?, private)
}

fn validate_directory(metadata: &fs::Metadata, private: bool) -> io::Result<()> {
    if !metadata.is_dir() {
        return Err(invalid(
            "disk queue path must be a directory, not a symlink",
        ));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let forbidden = if private { 0o077 } else { 0o022 };
        if metadata.uid() != rustix::process::geteuid().as_raw() || metadata.mode() & forbidden != 0
        {
            return Err(io::Error::new(
                ErrorKind::PermissionDenied,
                "disk queue directory has an unsafe owner or permissions",
            ));
        }
    }
    Ok(())
}

fn reject_non_regular_file(path: &Path) -> io::Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if !metadata.is_file() => {
            Err(invalid("disk queue metadata must be a regular file"))
        }
        Ok(_) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error),
    }
}

fn load_entries(path: &Path) -> io::Result<VecDeque<Entry>> {
    let mut entries = Vec::new();
    for file in fs::read_dir(path)? {
        let file = file?;
        let name = file.file_name();
        if name.to_string_lossy().starts_with(TEMP_PREFIX) && file.file_type()?.is_file() {
            fs::remove_file(file.path())?;
            continue;
        }
        let name = Path::new(&name);
        if name.extension().is_some_and(|extension| extension == "wal") {
            return Err(invalid(
                "found a segmented WAL; select a separate disk queue directory",
            ));
        }
        if name
            .extension()
            .is_none_or(|extension| extension != "batch")
        {
            continue;
        }
        let (number, id) = name
            .file_stem()
            .and_then(|stem| stem.to_str())
            .and_then(|stem| stem.split_at_checked(20))
            .and_then(|(number, suffix)| {
                let sequence = number.parse::<u64>().ok()?;
                let id = suffix.strip_prefix('-')?;
                let uuid = Uuid::parse_str(id).ok()?;
                (!uuid.is_nil() && uuid.to_string() == id && format!("{sequence:020}") == number)
                    .then_some((sequence, uuid))
            })
            .ok_or_else(|| invalid("invalid disk queue file name"))?;
        let metadata = file.metadata()?;
        if !metadata.is_file() {
            return Err(invalid("disk queue record must be a regular file"));
        }
        entries.push(Entry {
            id,
            number,
            bytes: metadata.len(),
        });
    }
    entries.sort_unstable_by_key(|entry| entry.number);
    if entries
        .windows(2)
        .any(|pair| pair[0].number == pair[1].number)
    {
        return Err(invalid("duplicate sequence numbers in disk queue"));
    }
    Ok(entries.into())
}

fn write_file(directory: &Path, target: &Path, parts: &[&[u8]]) -> io::Result<()> {
    synced_temp_file(directory, parts)?
        .persist_noclobber(target)
        .map_err(|error| error.error)?;
    Ok(())
}

fn synced_temp_file(directory: &Path, parts: &[&[u8]]) -> io::Result<tempfile::NamedTempFile> {
    let mut file = tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .tempfile_in(directory)?;
    for part in parts {
        file.write_all(part)?;
    }
    file.as_file().sync_all()?;
    Ok(file)
}

fn checksum(id: Uuid, header: &[u8], payload: &[u8]) -> u32 {
    crc32c_append(
        crc32c_append(crc32c::crc32c(id.as_bytes()), header),
        payload,
    )
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use futures::FutureExt;

    use super::*;

    const DESTINATION_URL: &str = "https://ingest.example.test";

    #[test]
    fn test_recovers_in_enqueue_order_and_removes_only_confirmed_batches()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let mut queue = Queue::open(
            path.clone(),
            MAX_FILE_BYTES,
            DEFAULT_MAX_FILES,
            DESTINATION_URL,
        )?;
        let first = Uuid::from_u128(2);
        let second = Uuid::from_u128(1);
        let batch = Batch::new(Source::KubernetesAudit, first, b"audit".to_vec())?;
        queue.append(&batch, None)?;
        queue.append(&batch, None)?;
        queue.append(
            &Batch::new(Source::Tetragon, second, b"process".to_vec())?,
            None,
        )?;
        assert!(queue.acknowledge(second).is_err());
        drop(queue);

        let abandoned = path.join(".spool-tmp-abandoned");
        fs::write(&abandoned, b"partial")?;
        let mut queue = Queue::open(
            path.clone(),
            MAX_FILE_BYTES,
            DEFAULT_MAX_FILES,
            DESTINATION_URL,
        )?;
        assert!(!abandoned.exists());
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(first));
        let status = queue.status();
        assert_eq!(status.files, 2);
        assert_eq!(
            status.bytes,
            (2 * HEADER_BYTES + b"audit".len() + b"process".len()) as u64
        );
        assert_eq!(status.max_bytes, MAX_FILE_BYTES);
        assert_eq!(status.max_files, DEFAULT_MAX_FILES);
        assert!(status.last_acknowledged_at.is_none());
        queue.acknowledge(first)?;
        assert!(queue.status().last_acknowledged_at.is_some());
        drop(queue);

        assert!(
            Queue::open(
                path.clone(),
                MAX_FILE_BYTES,
                DEFAULT_MAX_FILES,
                "https://other.example.test"
            )
            .is_err()
        );
        let mut queue = Queue::open(path, MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL)?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(second));
        queue.acknowledge(second)?;
        assert!(queue.front()?.is_none());
        assert!(queue.status().oldest_age.is_none());
        Ok(())
    }

    #[test]
    fn test_rejects_a_queue_limit_smaller_than_one_maximum_batch()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        assert!(matches!(
            Queue::open(
                path.clone(),
                MAX_FILE_BYTES - 1,
                DEFAULT_MAX_FILES,
                DESTINATION_URL
            ),
            Err(error) if error.kind() == ErrorKind::InvalidInput
        ));
        Queue::open(path, MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL)?;
        Ok(())
    }

    #[test]
    fn test_capacity_is_released_only_after_an_acknowledgement()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let mut queue = Queue::open(
            directory.path().join("spool"),
            MAX_FILE_BYTES,
            DEFAULT_MAX_FILES,
            DESTINATION_URL,
        )?;
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        queue.append(
            &Batch::new(Source::KubernetesAudit, first, vec![1; MAX_PAYLOAD_BYTES])?,
            None,
        )?;
        let batch = Batch::new(Source::DeploymentChange, second, b"change".to_vec())?;
        let space_available = Arc::clone(&queue.space_available);
        let waiter = space_available.notified();
        assert!(
            matches!(queue.append(&batch, None), Err(error) if error.kind() == ErrorKind::StorageFull)
        );
        assert!(space_available.notified().now_or_never().is_none());
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(first));
        queue.acknowledge(first)?;
        assert_eq!(waiter.now_or_never(), Some(()));
        queue.append(&batch, None)?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(second));
        Ok(())
    }

    #[test]
    fn test_replays_the_next_record_after_corruption() -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let id = Uuid::from_u128(1);
        let next_id = Uuid::from_u128(2);
        let mut queue = Queue::open(
            path.clone(),
            MAX_FILE_BYTES,
            DEFAULT_MAX_FILES,
            DESTINATION_URL,
        )?;
        queue.append(
            &Batch::new(Source::Tetragon, id, b"process".to_vec())?,
            None,
        )?;
        queue.append(
            &Batch::new(Source::Tetragon, next_id, b"next".to_vec())?,
            None,
        )?;
        let entry = queue
            .entries
            .front()
            .copied()
            .ok_or_else(|| invalid("missing test record"))?;
        let file = entry.path(&path);
        let mut bytes = fs::read(&file)?;
        if let Some(byte) = bytes.last_mut() {
            *byte ^= 1;
        }
        fs::write(&file, &bytes)?;
        drop(queue);

        let mut queue = Queue::open(
            path.clone(),
            MAX_FILE_BYTES,
            DEFAULT_MAX_FILES,
            DESTINATION_URL,
        )?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(next_id));
        assert!(!file.exists());
        assert_eq!(fs::read(entry.quarantine_path(&path))?, bytes);
        let status = queue.status();
        assert_eq!(status.quarantined_files, 1);
        assert_eq!(status.quarantined_total, 1);
        drop(queue);

        let mut queue = Queue::open(path, MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL)?;
        let status = queue.status();
        assert_eq!(status.quarantined_files, 1);
        assert_eq!(status.quarantined_total, 0);
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(next_id));
        queue.acknowledge(next_id)?;
        assert!(queue.front()?.is_none());
        Ok(())
    }

    #[test]
    fn test_file_limit_and_truncated_record_on_open() -> Result<(), Box<dyn std::error::Error>> {
        // Permit only one pending batch file so the byte limit is never reached here.
        const MAX_FILES: usize = 1;
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let first = Batch::new(Source::Tetragon, Uuid::from_u128(1), b"first".to_vec())?;
        let second = Batch::new(Source::Tetragon, Uuid::from_u128(2), b"second".to_vec())?;
        let mut queue = Queue::open(path.clone(), MAX_FILE_BYTES, MAX_FILES, DESTINATION_URL)?;
        queue.append(&first, None)?;
        queue.append(&first, None)?;
        assert!(
            matches!(queue.append(&second, None), Err(error) if error.kind() == ErrorKind::StorageFull)
        );
        let entry = queue
            .entries
            .front()
            .copied()
            .ok_or_else(|| invalid("missing test record"))?;
        drop(queue);
        fs::write(entry.path(&path), [])?;

        let mut queue = Queue::open(path.clone(), MAX_FILE_BYTES, MAX_FILES, DESTINATION_URL)?;
        let space_available = Arc::clone(&queue.space_available);
        let first_waiter = space_available.notified();
        let second_waiter = space_available.notified();
        assert!(queue.front()?.is_none());
        assert!(entry.quarantine_path(&path).is_file());
        assert_eq!(first_waiter.now_or_never(), Some(()));
        assert_eq!(second_waiter.now_or_never(), Some(()));
        queue.append(&second, None)?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(second.id));
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn test_rejects_symlinks_and_non_private_queue_directories()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::{PermissionsExt, symlink};

        let directory = tempfile::tempdir()?;
        let actual = directory.path().join("actual");
        let alias = directory.path().join("alias");
        fs::create_dir(&actual)?;
        symlink(&actual, &alias)?;
        assert!(Queue::open(alias, MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL).is_err());
        assert!(!actual.join(".lock").exists());

        fs::set_permissions(&actual, fs::Permissions::from_mode(0o775))?;
        assert!(
            matches!(Queue::open(actual.clone(), MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL), Err(error) if error.kind() == ErrorKind::PermissionDenied)
        );
        assert!(!actual.join(".lock").exists());

        fs::set_permissions(&actual, fs::Permissions::from_mode(0o700))?;
        let sentinel = directory.path().join("sentinel");
        fs::write(&sentinel, b"external file")?;
        symlink(&sentinel, actual.join(".lock"))?;
        assert!(Queue::open(actual, MAX_FILE_BYTES, DEFAULT_MAX_FILES, DESTINATION_URL).is_err());
        assert_eq!(fs::read(&sentinel)?, b"external file");
        Ok(())
    }
}
