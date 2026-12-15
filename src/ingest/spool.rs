use std::collections::{HashMap, VecDeque};
use std::fs::{self, DirBuilder, File, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crc32c::crc32c_append;
use tokio::sync::Mutex;
use uuid::Uuid;

use super::batch::{Batch, MAX_PAYLOAD_BYTES, Source};

const DESTINATION: &str = "destination";
const TEMP_PREFIX: &str = ".spool-tmp-";
const FORMAT_VERSION: u8 = 1;
// One byte each for the format version and source, followed by a four-byte CRC32C.
const HEADER_BYTES: usize = 6;
// Maximum on-disk size of one batch, including its header.
const MAX_FILE_BYTES: u64 = (MAX_PAYLOAD_BYTES + HEADER_BYTES) as u64;
const STATS_INTERVAL: Duration = Duration::from_secs(30);

// 4 MiB gives delivery and webhook tests room to queue batches without testing backpressure.
#[cfg(test)]
pub(crate) const TEST_SPOOL_LIMIT_BYTES: u64 = 4 * 1024 * 1024;

pub(crate) struct Spool {
    state: Arc<Mutex<Queue>>,
}

impl Spool {
    pub(crate) async fn open(
        path: PathBuf,
        max_bytes: u64,
        destination: String,
    ) -> io::Result<Self> {
        let state = tokio::task::spawn_blocking(move || Queue::open(path, max_bytes, &destination))
            .await
            .map_err(io::Error::other)??;
        Ok(Self {
            state: Arc::new(Mutex::new(state)),
        })
    }

    pub(super) async fn append(&self, batch: Arc<Batch>) -> io::Result<()> {
        self.on_disk(move |queue| queue.append(&batch)).await
    }

    pub(super) async fn front(&self) -> io::Result<Option<Batch>> {
        self.on_disk(Queue::front).await
    }

    pub(super) async fn acknowledge(&self, id: Uuid) -> io::Result<()> {
        self.on_disk(move |queue| queue.acknowledge(id)).await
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

    fn read(self, directory: &Path) -> io::Result<Batch> {
        let mut file = File::open(self.path(directory))?;
        let mut header = [0; HEADER_BYTES];
        file.read_exact(&mut header)?;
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
        Batch::new(source, self.id, payload).map_err(io::Error::other)
    }
}

struct Queue {
    path: PathBuf,
    directory: File,
    _lock: File,
    entries: VecDeque<Entry>,
    by_id: HashMap<Uuid, Entry>,
    bytes_used: u64,
    max_bytes: u64,
    next_number: u64,
    directory_dirty: bool,
    last_stats: Instant,
}

impl Queue {
    fn open(path: PathBuf, max_bytes: u64, destination: &str) -> io::Result<Self> {
        if max_bytes < MAX_FILE_BYTES {
            return Err(io::Error::new(
                ErrorKind::InvalidInput,
                "disk queue limit must fit one maximum-size batch",
            ));
        }
        let mut builder = DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        let lock = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(path.join(".lock"))?;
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
            .map_or(0, |entry| entry.number)
            .checked_add(1)
            .ok_or_else(|| invalid("disk queue sequence exhausted"))?;
        let bytes_used = entries.iter().map(|entry| entry.bytes).sum();
        let by_id: HashMap<_, _> = entries.iter().map(|entry| (entry.id, *entry)).collect();
        if by_id.len() != entries.len() {
            return Err(invalid("duplicate UUIDs in disk queue"));
        }

        tracing::info!(
            bytes = bytes_used,
            limit_bytes = max_bytes,
            batches = entries.len(),
            "Opened disk queue"
        );
        Ok(Self {
            path,
            directory,
            _lock: lock,
            entries,
            by_id,
            bytes_used,
            max_bytes,
            next_number,
            directory_dirty: false,
            last_stats: Instant::now(),
        })
    }

    fn append(&mut self, batch: &Batch) -> io::Result<()> {
        if let Some(entry) = self.by_id.get(&batch.id) {
            let existing = entry.read(&self.path)?;
            if existing.source != batch.source || existing.payload != batch.payload {
                return Err(io::Error::new(
                    ErrorKind::AlreadyExists,
                    "queued batch UUID has different content",
                ));
            }
            return self.sync_directory();
        }

        let bytes = (batch.payload.len() + HEADER_BYTES) as u64;
        if bytes > self.max_bytes.saturating_sub(self.bytes_used) {
            return Err(io::Error::new(
                ErrorKind::StorageFull,
                "configured disk queue limit reached",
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
        self.sync_directory()
    }

    fn front(&mut self) -> io::Result<Option<Batch>> {
        self.sync_directory()?;
        if self.last_stats.elapsed() >= STATS_INTERVAL {
            tracing::info!(
                bytes = self.bytes_used,
                limit_bytes = self.max_bytes,
                batches = self.entries.len(),
                "Disk queue usage"
            );
            self.last_stats = Instant::now();
        }
        self.entries
            .front()
            .map(|entry| entry.read(&self.path))
            .transpose()
    }

    fn acknowledge(&mut self, id: Uuid) -> io::Result<()> {
        let entry = self
            .entries
            .front()
            .filter(|entry| entry.id == id)
            .copied()
            .ok_or_else(|| {
                io::Error::new(
                    ErrorKind::InvalidInput,
                    "disk queue acknowledgement is out of order",
                )
            })?;
        fs::remove_file(entry.path(&self.path))?;
        self.directory_dirty = true;
        self.entries.pop_front();
        self.by_id.remove(&entry.id);
        self.bytes_used -= entry.bytes;
        self.sync_directory()
    }

    fn sync_directory(&mut self) -> io::Result<()> {
        if self.directory_dirty {
            self.directory.sync_all()?;
            self.directory_dirty = false;
        }
        Ok(())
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
        let bytes = metadata.len();
        if !metadata.is_file() || !(HEADER_BYTES as u64 + 1..=MAX_FILE_BYTES).contains(&bytes) {
            return Err(invalid("invalid disk queue file size or type"));
        }
        entries.push(Entry { id, number, bytes });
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
    let mut file = tempfile::Builder::new()
        .prefix(TEMP_PREFIX)
        .tempfile_in(directory)?;
    for part in parts {
        file.write_all(part)?;
    }
    file.as_file().sync_all()?;
    file.persist_noclobber(target)
        .map_err(|error| error.error)?;
    Ok(())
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
    use super::*;

    const DESTINATION_URL: &str = "https://ingest.example.test";

    #[test]
    fn test_recovers_in_enqueue_order_and_removes_only_confirmed_batches()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let mut queue = Queue::open(path.clone(), MAX_FILE_BYTES, DESTINATION_URL)?;
        let first = Uuid::from_u128(2);
        let second = Uuid::from_u128(1);
        let batch = Batch::new(Source::KubernetesAudit, first, b"audit".to_vec())?;
        queue.append(&batch)?;
        queue.append(&batch)?;
        queue.append(&Batch::new(Source::Tetragon, second, b"process".to_vec())?)?;
        assert!(queue.acknowledge(second).is_err());
        drop(queue);

        let abandoned = path.join(".spool-tmp-abandoned");
        fs::write(&abandoned, b"partial")?;
        let mut queue = Queue::open(path.clone(), MAX_FILE_BYTES, DESTINATION_URL)?;
        assert!(!abandoned.exists());
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(first));
        queue.acknowledge(first)?;
        drop(queue);

        assert!(Queue::open(path.clone(), MAX_FILE_BYTES, "https://other.example.test").is_err());
        let mut queue = Queue::open(path, MAX_FILE_BYTES, DESTINATION_URL)?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(second));
        queue.acknowledge(second)?;
        assert!(queue.front()?.is_none());
        Ok(())
    }

    #[test]
    fn test_capacity_is_released_only_after_an_acknowledgement()
    -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let mut queue = Queue::open(
            directory.path().join("spool"),
            MAX_FILE_BYTES,
            DESTINATION_URL,
        )?;
        let first = Uuid::from_u128(1);
        let second = Uuid::from_u128(2);
        queue.append(&Batch::new(
            Source::KubernetesAudit,
            first,
            vec![1; MAX_PAYLOAD_BYTES],
        )?)?;
        let batch = Batch::new(Source::DeploymentChange, second, b"change".to_vec())?;
        assert!(
            matches!(queue.append(&batch), Err(error) if error.kind() == ErrorKind::StorageFull)
        );
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(first));
        queue.acknowledge(first)?;
        queue.append(&batch)?;
        assert_eq!(queue.front()?.map(|batch| batch.id), Some(second));
        Ok(())
    }

    #[test]
    fn test_does_not_send_or_remove_a_corrupted_record() -> Result<(), Box<dyn std::error::Error>> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("spool");
        let id = Uuid::from_u128(1);
        let mut queue = Queue::open(path.clone(), MAX_FILE_BYTES, DESTINATION_URL)?;
        queue.append(&Batch::new(Source::Tetragon, id, b"process".to_vec())?)?;
        let entry = queue
            .entries
            .front()
            .ok_or_else(|| invalid("missing test record"))?;
        let file = entry.path(&path);
        let mut bytes = fs::read(&file)?;
        if let Some(byte) = bytes.last_mut() {
            *byte ^= 1;
        }
        fs::write(&file, &bytes)?;
        drop(queue);

        let mut queue = Queue::open(path, MAX_FILE_BYTES, DESTINATION_URL)?;
        assert!(matches!(queue.front(), Err(error) if error.kind() == ErrorKind::InvalidData));
        assert_eq!(fs::read(file)?, bytes);
        Ok(())
    }
}
