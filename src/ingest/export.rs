use std::fs::Metadata;
use std::io;
use std::os::unix::fs::MetadataExt;
use std::path::Path;
use std::time::Duration;

use thiserror::Error;
use tokio::fs::{self, File};
use tokio::io::{AsyncBufReadExt, AsyncSeekExt, BufReader, SeekFrom};
use tokio::sync::Notify;
use uuid::Uuid;

use super::batch::{Batch, BatchError, MAX_PAYLOAD_BYTES, Source};
use super::delivery::{Publisher, SendError, Sender};

/// Maximum records per outgoing batch.
const MAX_BATCH_EVENTS: usize = 500;
const POLL_INTERVAL: Duration = Duration::from_millis(250);

#[derive(Debug, Error)]
pub(crate) enum CollectError {
    #[error("could not read the event export")]
    Export(#[from] io::Error),
    #[error(transparent)]
    Send(#[from] SendError<BatchError>),
}

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    sender: &Sender<P>,
    ready: &Notify,
    source: Source,
    batch_namespace: Uuid,
    select: fn(&[u8]) -> Option<Vec<u8>>,
) -> Result<(), CollectError> {
    let mut export = Export::default();
    let mut buffer = Vec::new();
    let mut payload = Vec::new();
    let mut events = 0;
    let mut reported_ready = false;
    let take_batch = |payload: &mut Vec<u8>| ExportBatch {
        source,
        namespace: batch_namespace,
        payload: std::mem::take(payload),
    };

    loop {
        let line = export.read_line(path, &mut buffer).await?;
        if !reported_ready && export.file.is_some() {
            ready.notify_one();
            reported_ready = true;
        }
        match line {
            ReadLine::Complete => {
                let record = select(&buffer);
                buffer.clear();
                let Some(record) = record else { continue };
                if record.len() >= MAX_PAYLOAD_BYTES {
                    tracing::warn!("exported event exceeds the ingest limit");
                    continue;
                }
                if events == MAX_BATCH_EVENTS
                    || payload.len() + record.len() + 1 > MAX_PAYLOAD_BYTES
                {
                    sender.send(take_batch(&mut payload)).await?;
                    events = 0;
                }
                payload.extend_from_slice(&record);
                payload.push(b'\n');
                events += 1;
            }
            ReadLine::Oversized => tracing::warn!("export line exceeds the ingest limit"),
            ReadLine::Pending => {
                if events > 0 {
                    sender.send(take_batch(&mut payload)).await?;
                    events = 0;
                }
                tokio::time::sleep(POLL_INTERVAL).await;
            }
        }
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
}

struct OpenExport {
    reader: BufReader<File>,
    device: u64,
    inode: u64,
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
            device: metadata.dev(),
            inode: metadata.ino(),
            offset: 0,
            rotation,
        }))
    }

    async fn successor(
        &self,
        active: &Path,
        active_metadata: &Metadata,
        previous: &Metadata,
    ) -> io::Result<Option<Self>> {
        let directory = active
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mut entries = fs::read_dir(directory).await?;
        let mut lower_bound = self.rotation;
        let mut archives = Vec::new();
        while let Some(entry) = entries.next_entry().await? {
            let path = entry.path();
            let Some(stamp) = rotation(active, &path) else {
                continue;
            };
            let metadata = match entry.metadata().await {
                Ok(metadata) if metadata.is_file() => metadata,
                Ok(_) => continue,
                Err(error) if error.kind() == io::ErrorKind::NotFound => continue,
                Err(error) => return Err(error),
            };
            if same_file(&metadata, previous) {
                lower_bound = Some(stamp);
            } else {
                archives.push((stamp, path, metadata));
            }
        }

        // If another rotation changed the directory during the scan, re-scan before
        // choosing a successor. Keep the old descriptor open until a successor is open.
        let Some(current) = file_metadata(active).await? else {
            return Ok(None);
        };
        if !same_file(&current, active_metadata) {
            return Ok(None);
        }

        archives.sort_unstable_by_key(|(stamp, _, _)| *stamp);
        for (stamp, path, metadata) in archives {
            let follows_previous = if let Some(lower_bound) = lower_bound {
                stamp > lower_bound
            } else {
                // The exporter can remove the previous archive while we still hold it
                // open. Its last write separates retained successors from older files.
                metadata.modified()? >= previous.modified()?
            };
            if follows_previous
                && let Some(next) = Self::open(&path, &metadata, Some(stamp)).await?
            {
                return Ok(Some(next));
            }
        }
        Self::open(active, &current, None).await
    }
}

fn same_file(left: &Metadata, right: &Metadata) -> bool {
    (left.dev(), left.ino()) == (right.dev(), right.ino())
}

impl Export {
    async fn read_line(&mut self, path: &Path, line: &mut Vec<u8>) -> io::Result<ReadLine> {
        loop {
            let file = if let Some(file) = &mut self.file {
                file
            } else {
                let Some(metadata) = file_metadata(path).await? else {
                    return Ok(ReadLine::Pending);
                };
                let Some(file) = OpenExport::open(path, &metadata, None).await? else {
                    return Ok(ReadLine::Pending);
                };
                self.file.insert(file)
            };

            let bytes = file.reader.fill_buf().await?;
            if bytes.is_empty() {
                let Some(metadata) = file_metadata(path).await? else {
                    return Ok(ReadLine::Pending);
                };
                if (metadata.dev(), metadata.ino()) != (file.device, file.inode) {
                    let previous = file.reader.get_ref().metadata().await?;
                    if previous.len() > file.offset {
                        continue;
                    }
                    let Some(next) = file.successor(path, &metadata, &previous).await? else {
                        return Ok(ReadLine::Pending);
                    };
                    self.file = Some(next);
                } else if metadata.len() < file.offset {
                    file.reader.seek(SeekFrom::Start(0)).await?;
                    file.offset = 0;
                } else {
                    return Ok(ReadLine::Pending);
                }
                line.clear();
                self.oversized = false;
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
                return Ok(if std::mem::take(&mut self.oversized) {
                    ReadLine::Oversized
                } else {
                    ReadLine::Complete
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use tokio::io::AsyncWriteExt;

    use super::*;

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
            fs::write(dir.path().join(first), b"before startup\n").await?;
            fs::write(&path, b"start\ntail\n").await?;
            let mut export = Export::default();
            let mut line = Vec::new();
            assert!(matches!(
                export.read_line(&path, &mut line).await?,
                ReadLine::Complete
            ));
            assert_eq!(line, b"start");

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
        }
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

        for (path, content, time) in [
            (&old, b"old\n".as_slice(), old_time),
            (&path, b"open\n", current_time),
            (&successor, b"retained\n", next_time),
        ] {
            fs::write(path, content).await?;
            std::fs::File::open(path)?.set_times(std::fs::FileTimes::new().set_modified(time))?;
        }
        let mut export = Export::default();
        let mut line = Vec::new();
        assert!(matches!(
            export.read_line(&path, &mut line).await?,
            ReadLine::Complete
        ));
        assert_eq!(line, b"open");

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
