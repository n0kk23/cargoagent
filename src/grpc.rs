use std::fs;
use std::io;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use prost::Message;
use rustls::RootCertStore;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use thiserror::Error;
use tokio::sync::{Mutex, mpsc, watch};
use tokio::time::{error::Elapsed, timeout};
use tokio_stream::{StreamExt, wrappers::ReceiverStream};
use tonic::transport::{self, Certificate, Channel, ClientTlsConfig, Endpoint, Identity};
use tonic::{Code, Status, Streaming};
use uuid::Uuid;
use x509_parser::extensions::GeneralName;
use x509_parser::pem::parse_x509_pem;

use crate::ingest::batch::{Batch, Source};
use crate::ingest::delivery::{
    DeliveryQueue, MAX_REPLAY_INTERVAL, Publisher, REPLAY_INTERVAL, Receipt,
};
use crate::readiness::all_ready;
use crate::secret::Secret;

#[expect(
    clippy::doc_markdown,
    clippy::trivially_copy_pass_by_ref,
    reason = "Prost and tonic generate the documentation and signatures in this module"
)]
mod proto {
    tonic::include_proto!("cargowatch.ingest.v1");
}

use proto::ingest_client::IngestClient;

const ATTEMPT_TIMEOUT: Duration = Duration::from_secs(15);
// A slow spool must leave the Ready RPC time to report contact on its own.
const DIAGNOSTICS_TIMEOUT: Duration = Duration::from_secs(1);
// One outstanding batch. Read and validate its receipt before sending the next.
const REQUEST_BUFFER_BATCHES: usize = 1;
const AGENT_URI_PREFIX: &str = "urn:cargowatch:agent:";
const BATCH_REJECTION_TYPE_URL: &str = "type.googleapis.com/cargowatch.ingest.v1.BatchRejection";

#[derive(Debug, Error)]
pub(crate) enum GrpcError {
    #[error("could not read the CA certificate")]
    CaFile(#[source] io::Error),
    #[error("could not read the agent certificate")]
    CertificateFile(#[source] io::Error),
    #[error("could not read the agent private key")]
    KeyFile(#[source] io::Error),
    #[error("gRPC endpoint must be an HTTPS address")]
    InvalidEndpoint,
    #[error("could not establish the gRPC connection")]
    Transport(#[from] transport::Error),
    #[error(
        "agent certificate must contain exactly one canonical CargoWatch agent UUID in its URI SAN"
    )]
    InvalidAgentIdentity,
    #[error("agent certificate is outside its validity period")]
    AgentCertificateValidity,
    #[error("agent certificate UUID {actual} does not match the expected UUID {expected}")]
    AgentIdentityMismatch { expected: Uuid, actual: Uuid },
    #[error("the ingest CA PEM contains no usable certificates")]
    InvalidCa,
    #[error("CargoWatch denied agent access ({0:?})")]
    Access(Code),
    #[error("CargoWatch rejected the request ({0:?})")]
    RejectedRequest(Code),
    #[error("CargoWatch permanently rejected the batch ({0:?})")]
    RejectedBatch(Code),
    #[error("CargoWatch is temporarily unavailable ({0:?})")]
    Unavailable(Code),
    #[error("gRPC request failed ({0:?})")]
    Request(Code),
    #[error("timed out waiting for CargoWatch")]
    Timeout(#[from] Elapsed),
    #[error("gRPC stream closed before returning a receipt")]
    MissingReceipt,
    #[error("gRPC stream closed before accepting a batch")]
    ClosedRequestStream,
    #[error("CargoWatch returned a receipt for a stream that sent no batches")]
    UnexpectedCheckReceipt,
    #[error("gRPC receipt contains an invalid batch ID")]
    InvalidReceiptId(#[from] uuid::Error),
    #[error("gRPC receipt batch ID is not a canonical UUID")]
    NonCanonicalReceiptId,
    #[error("gRPC receipt batch ID does not match")]
    ReceiptMismatch,
}

fn batch_status(status: Status, id: Uuid) -> GrpcError {
    let code = status.code();
    if matches!(code, Code::InvalidArgument | Code::ResourceExhausted)
        && let Ok(rich_status) = tonic_types::pb::Status::decode(status.details())
        && rich_status.code == i32::from(code)
        && let [detail] = rich_status.details.as_slice()
        && detail.type_url == BATCH_REJECTION_TYPE_URL
        && let Ok(rejection) = proto::BatchRejection::decode(detail.value.as_slice())
        && rejection.id == id.to_string()
    {
        return GrpcError::RejectedBatch(code);
    }
    status.into()
}

impl From<Status> for GrpcError {
    fn from(status: Status) -> Self {
        let code = status.code();
        match code {
            Code::Unauthenticated | Code::PermissionDenied => Self::Access(code),
            Code::InvalidArgument => Self::RejectedRequest(code),
            Code::Unavailable | Code::DeadlineExceeded => Self::Unavailable(code),
            // ResourceExhausted can describe a request size limit or temporary
            // pressure. A gRPC status alone is insufficient to discard a batch.
            _ => Self::Request(code),
        }
    }
}

fn agent_identity(certificate: &[u8], expected: Option<Uuid>) -> Result<Uuid, GrpcError> {
    let (_, pem) = parse_x509_pem(certificate).map_err(|_| GrpcError::InvalidAgentIdentity)?;
    if pem.label != "CERTIFICATE" {
        return Err(GrpcError::InvalidAgentIdentity);
    }
    let certificate = pem
        .parse_x509()
        .map_err(|_| GrpcError::InvalidAgentIdentity)?;
    let san = certificate
        .subject_alternative_name()
        .map_err(|_| GrpcError::InvalidAgentIdentity)?
        .ok_or(GrpcError::InvalidAgentIdentity)?;
    let mut uris = san
        .value
        .general_names
        .iter()
        .filter_map(|name| match name {
            GeneralName::URI(uri) => Some(*uri),
            _ => None,
        });
    let raw = uris
        .next()
        .and_then(|uri| uri.strip_prefix(AGENT_URI_PREFIX))
        .ok_or(GrpcError::InvalidAgentIdentity)?;
    let id = Uuid::parse_str(raw).map_err(|_| GrpcError::InvalidAgentIdentity)?;
    if uris.next().is_some() || id.is_nil() || id.to_string() != raw {
        return Err(GrpcError::InvalidAgentIdentity);
    }
    if let Some(expected) = expected {
        if id != expected {
            return Err(GrpcError::AgentIdentityMismatch {
                expected,
                actual: id,
            });
        }
        if !certificate.validity().is_valid() {
            return Err(GrpcError::AgentCertificateValidity);
        }
    }
    Ok(id)
}

#[derive(Clone)]
pub(crate) struct GrpcPublisher {
    channel: Channel,
    stream: Arc<Mutex<Option<BatchStream>>>,
}

pub(crate) struct GrpcEndpoint {
    pub(crate) agent_id: Uuid,
    endpoint: Endpoint,
}

struct BatchStream {
    requests: mpsc::Sender<proto::Batch>,
    receipts: Streaming<proto::Receipt>,
}

impl BatchStream {
    async fn open(channel: Channel, first: proto::Batch, id: Uuid) -> Result<Self, GrpcError> {
        let (requests, pending) = mpsc::channel(REQUEST_BUFFER_BATCHES);
        // Supply the first batch while tonic awaits the response headers.
        let batches = tokio_stream::once(first).chain(ReceiverStream::new(pending));
        let receipts = IngestClient::new(channel)
            .stream(batches)
            .await
            .map_err(|status| batch_status(status, id))?
            .into_inner();
        Ok(Self { requests, receipts })
    }
}

impl GrpcEndpoint {
    pub(crate) fn from_pem_files(
        address: String,
        ca: &Path,
        certificate: &Path,
        key: &Path,
        connect_timeout: Duration,
        expected_agent_id: Option<Uuid>,
    ) -> Result<Self, GrpcError> {
        let ca = fs::read(ca).map_err(GrpcError::CaFile)?;
        if expected_agent_id.is_some() {
            let certificates = CertificateDer::pem_slice_iter(&ca)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|_| GrpcError::InvalidCa)?;
            let (usable, _) = RootCertStore::empty().add_parsable_certificates(certificates);
            if usable == 0 {
                return Err(GrpcError::InvalidCa);
            }
        }
        let certificate = fs::read(certificate).map_err(GrpcError::CertificateFile)?;
        let agent_id = agent_identity(&certificate, expected_agent_id)?;
        let key = Secret::new(fs::read(key).map_err(GrpcError::KeyFile)?);
        let tls = ClientTlsConfig::new()
            .ca_certificate(Certificate::from_pem(ca))
            .identity(Identity::from_pem(certificate, key.reveal()));

        let endpoint = Endpoint::from_shared(address).map_err(|_| GrpcError::InvalidEndpoint)?;
        if endpoint.uri().scheme_str() != Some("https") || endpoint.uri().host().is_none() {
            return Err(GrpcError::InvalidEndpoint);
        }
        Ok(Self {
            agent_id,
            endpoint: endpoint.connect_timeout(connect_timeout).tls_config(tls)?,
        })
    }

    pub(crate) fn publisher(self) -> GrpcPublisher {
        GrpcPublisher {
            // An RPC can time out while the shared lazy channel is still dialing
            // an endpoint that disappeared during a rollout.
            channel: self.endpoint.connect_lazy(),
            stream: Arc::default(),
        }
    }

    pub(crate) async fn check(&self) -> Result<(), GrpcError> {
        timeout(ATTEMPT_TIMEOUT, async {
            let channel = self.endpoint.connect().await?;
            // CargoWatch authenticates the certificate before reading the first batch.
            // An empty stream finishes without querying the registry or publishing.
            let receipt = IngestClient::new(channel)
                .stream(tokio_stream::empty::<proto::Batch>())
                .await?
                .into_inner()
                .message()
                .await?;
            if receipt.is_some() {
                return Err(GrpcError::UnexpectedCheckReceipt);
            }
            Ok(())
        })
        .await?
    }
}

impl GrpcPublisher {
    pub(crate) async fn report_ready(
        &self,
        source: Source,
        node_name: String,
        report_interval_seconds: i32,
        queue: &DeliveryQueue<Self>,
        mut readiness: watch::Receiver<Vec<bool>>,
    ) {
        let mut request = proto::ReadyRequest {
            agent_version: env!("CARGO_PKG_VERSION").to_owned(),
            node_name,
            source: proto::Source::from(source).into(),
            report_interval_seconds,
            diagnostics: None,
        };
        let report_interval =
            Duration::from_secs(u64::from(report_interval_seconds.unsigned_abs()));
        let mut retry_delay = REPLAY_INTERVAL;
        let reads_export = matches!(source, Source::Tetragon | Source::Hubble);
        loop {
            if readiness
                .wait_for(|sources| all_ready(sources))
                .await
                .is_err()
            {
                return;
            }
            request.diagnostics =
                match timeout(DIAGNOSTICS_TIMEOUT, queue.diagnostics(reads_export)).await {
                    Ok(Ok(snapshot)) => Some(proto::CollectorDiagnostics {
                        queue_bytes: i64::try_from(snapshot.bytes).unwrap_or(i64::MAX),
                        queue_batches: i64::try_from(snapshot.batches).unwrap_or(i64::MAX),
                        unacknowledged_seconds: snapshot
                            .unacknowledged
                            .map(|age| i64::try_from(age.as_secs()).unwrap_or(i64::MAX)),
                        discarded_records: snapshot
                            .discarded_records
                            .map(|total| i64::try_from(total).unwrap_or(i64::MAX)),
                    }),
                    Ok(Err(error)) => {
                        tracing::warn!(%error, "Could not read queue diagnostics for Ready");
                        None
                    }
                    Err(_) => {
                        tracing::warn!("Timed out reading queue diagnostics for Ready");
                        None
                    }
                };
            let mut client = IngestClient::new(self.channel.clone());
            let result = tokio::select! {
                biased;
                _ = readiness.wait_for(|sources| !all_ready(sources)) => continue,
                result = timeout(ATTEMPT_TIMEOUT, client.ready(request.clone())) => result,
            };
            let error = match result {
                Ok(Ok(_)) => {
                    retry_delay = REPLAY_INTERVAL;
                    tokio::time::sleep(report_interval).await;
                    continue;
                }
                Ok(Err(status)) => GrpcError::from(status),
                Err(error) => GrpcError::from(error),
            };
            let wait = retry_delay.min(report_interval);
            tracing::warn!(%error, retry_seconds = wait.as_secs(), "Agent readiness report failed");
            tokio::time::sleep(wait).await;
            retry_delay = (retry_delay * 2).min(MAX_REPLAY_INTERVAL);
        }
    }
}

impl Publisher for GrpcPublisher {
    type Error = GrpcError;

    fn is_permanent_rejection(error: &Self::Error) -> bool {
        matches!(error, GrpcError::RejectedBatch(_))
    }

    async fn publish(&self, batch: Batch) -> Result<Receipt, GrpcError> {
        let Batch {
            source,
            id,
            payload,
        } = batch;
        let batch = proto::Batch {
            id: id.to_string(),
            source: proto::Source::from(source).into(),
            payload: payload.into(),
        };
        let mut shared = self.stream.lock().await;
        // A timeout or cancellation can leave a receipt unread. Reuse the
        // stream only after validating the receipt for the current batch.
        let active = shared.take();
        let (stream, receipt) = timeout(ATTEMPT_TIMEOUT, async {
            let mut stream = if let Some(stream) = active {
                stream
                    .requests
                    .send(batch)
                    .await
                    .map_err(|_| GrpcError::ClosedRequestStream)?;
                stream
            } else {
                BatchStream::open(self.channel.clone(), batch, id).await?
            };
            let receipt = stream
                .receipts
                .message()
                .await
                .map_err(|status| batch_status(status, id))?
                .ok_or(GrpcError::MissingReceipt)?;
            let batch_id = Uuid::parse_str(&receipt.id)?;
            if batch_id.to_string() != receipt.id {
                return Err(GrpcError::NonCanonicalReceiptId);
            }
            if batch_id != id {
                return Err(GrpcError::ReceiptMismatch);
            }
            Ok::<_, GrpcError>((stream, receipt))
        })
        .await??;
        *shared = Some(stream);
        Ok(Receipt {
            batch_id: id,
            duplicate: receipt.duplicate,
        })
    }
}

impl From<Source> for proto::Source {
    fn from(source: Source) -> Self {
        match source {
            Source::KubernetesAudit => Self::KubernetesAudit,
            Source::Hubble => Self::CiliumHubble,
            Source::Tetragon => Self::Tetragon,
            Source::DeploymentChange => Self::KubernetesDeploymentChange,
            Source::ImageObservation => Self::KubernetesImageObservation,
            Source::PodSecurity => Self::KubernetesPodSecurity,
        }
    }
}

#[cfg(test)]
mod tests {
    use std::pin::Pin;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::net::TcpListener;
    use tokio_stream::{Stream, wrappers::TcpListenerStream};
    use tonic::transport::Server;
    use tonic::{Request, Response};

    use proto::ingest_server::{Ingest, IngestServer};

    use super::*;
    use crate::ingest::audit::AuditBatch;
    use crate::ingest::delivery::{DeliveryError, DeliveryQueue};
    use crate::ingest::spool::{DEFAULT_MAX_FILES, Spool, TEST_SPOOL_LIMIT_BYTES};

    const FIRST_BATCH: Uuid = Uuid::from_u128(1);
    const RETRIED_BATCH: Uuid = Uuid::from_u128(2);
    const LAST_BATCH: Uuid = Uuid::from_u128(3);

    #[derive(Default)]
    struct TestIngest {
        streams: Arc<AtomicUsize>,
        reject_first: Arc<std::sync::Mutex<Option<Status>>>,
    }

    #[tonic::async_trait]
    impl Ingest for TestIngest {
        type StreamStream = Pin<Box<dyn Stream<Item = Result<proto::Receipt, Status>> + Send>>;

        async fn ready(&self, _: Request<proto::ReadyRequest>) -> Result<Response<()>, Status> {
            Ok(Response::new(()))
        }

        async fn stream(
            &self,
            request: Request<Streaming<proto::Batch>>,
        ) -> Result<Response<Self::StreamStream>, Status> {
            let initial_stream = self.streams.fetch_add(1, Ordering::Relaxed) == 0;
            let reject_first = Arc::clone(&self.reject_first);
            let receipts = request.into_inner().map(move |batch| {
                let batch = batch?;
                if batch.id == FIRST_BATCH.to_string()
                    && let Some(status) = reject_first
                        .lock()
                        .map_err(|_| Status::internal("test state poisoned"))?
                        .clone()
                {
                    return Err(status);
                }
                let retry = batch.id == RETRIED_BATCH.to_string();
                Ok(proto::Receipt {
                    id: if initial_stream && retry {
                        FIRST_BATCH.to_string()
                    } else {
                        batch.id
                    },
                    duplicate: retry && !initial_stream,
                })
            });
            Ok(Response::new(Box::pin(receipts)))
        }
    }

    fn rejection_status(code: Code, id: Uuid) -> Status {
        let detail = proto::BatchRejection { id: id.to_string() };
        let details = tonic_types::pb::Status {
            code: i32::from(code),
            message: "fixture rejection".into(),
            details: vec![prost_types::Any {
                type_url: BATCH_REJECTION_TYPE_URL.into(),
                value: detail.encode_to_vec(),
            }],
        };
        Status::with_details(
            code,
            details.message.clone(),
            details.encode_to_vec().into(),
        )
    }

    #[test]
    fn test_rejects_an_invalid_agent_certificate() {
        assert!(matches!(
            agent_identity(b"invalid", None),
            Err(GrpcError::InvalidAgentIdentity)
        ));
    }

    #[tokio::test]
    async fn test_retains_rejected_head_and_delivers_in_order_after_recovery()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
        let ingest = TestIngest::default();
        let reject_first = Arc::clone(&ingest.reject_first);
        let server = tokio::spawn(
            Server::builder()
                .add_service(IngestServer::new(ingest))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let directory = tempfile::tempdir()?;
        let queue = DeliveryQueue::new(
            GrpcPublisher {
                channel: endpoint.connect_lazy(),
                stream: Arc::default(),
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
        for id in [FIRST_BATCH, LAST_BATCH] {
            queue
                .write(AuditBatch::new(id, b"fixture".to_vec())?, None)
                .await?;
        }

        let reject = |status| -> io::Result<()> {
            *reject_first
                .lock()
                .map_err(|_| io::Error::other("test state poisoned"))? = status;
            Ok(())
        };
        for status in [
            Status::invalid_argument("fixture rejection"),
            Status::permission_denied("fixture rejection"),
            Status::unavailable("fixture rejection"),
            Status::resource_exhausted("fixture rejection"),
            rejection_status(Code::InvalidArgument, LAST_BATCH),
        ] {
            let code = status.code();
            reject(Some(status))?;
            let Err(DeliveryError::Publish { batch_id, error }) = queue.flush(LAST_BATCH).await
            else {
                return Err(io::Error::other("expected the first batch to block delivery").into());
            };
            assert_eq!(batch_id, FIRST_BATCH);
            assert!(match error {
                GrpcError::RejectedRequest(actual) =>
                    actual == Code::InvalidArgument && actual == code,
                GrpcError::Access(actual) => actual == Code::PermissionDenied && actual == code,
                GrpcError::Unavailable(actual) => actual == Code::Unavailable && actual == code,
                GrpcError::Request(actual) => actual == Code::ResourceExhausted && actual == code,
                _ => false,
            });
        }
        reject(None)?;
        assert_eq!(
            queue
                .flush(FIRST_BATCH)
                .await?
                .ok_or("first batch lost")?
                .batch_id,
            FIRST_BATCH
        );
        assert_eq!(
            queue
                .flush(LAST_BATCH)
                .await?
                .ok_or("second batch lost")?
                .batch_id,
            LAST_BATCH
        );
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn test_quarantines_the_matching_rejection_and_delivers_the_next_batch()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
        let code = Code::ResourceExhausted;
        let ingest = TestIngest {
            reject_first: Arc::new(std::sync::Mutex::new(Some(rejection_status(
                code,
                FIRST_BATCH,
            )))),
            ..TestIngest::default()
        };
        let streams = Arc::clone(&ingest.streams);
        let server = tokio::spawn(
            Server::builder()
                .add_service(IngestServer::new(ingest))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let directory = tempfile::tempdir()?;
        let queue = DeliveryQueue::new(
            GrpcPublisher {
                channel: endpoint.connect_lazy(),
                stream: Arc::default(),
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
        let spool = directory.path().join("spool");
        let first = AuditBatch::new(FIRST_BATCH, b"rejected".to_vec())?;
        queue.write(first, None).await?;
        let original = fs::read_dir(&spool)?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|entry| entry.path().extension().is_some_and(|ext| ext == "batch"))
            .ok_or("queued batch file missing")?;
        let bytes = fs::read(original.path())?;
        let last = AuditBatch::new(LAST_BATCH, b"accepted".to_vec())?;
        assert_eq!(
            queue
                .import(last.into())
                .await?
                .ok_or("no receipt")?
                .batch_id,
            LAST_BATCH
        );
        assert_eq!(streams.load(Ordering::Relaxed), 2);
        assert!(!original.path().exists());
        let quarantined = fs::read_dir(&spool)?
            .collect::<io::Result<Vec<_>>>()?
            .into_iter()
            .find(|entry| {
                entry
                    .file_name()
                    .to_string_lossy()
                    .starts_with("quarantine-")
            })
            .ok_or("quarantined batch file missing")?;
        assert_eq!(fs::read(quarantined.path())?, bytes);

        let rejected = AuditBatch::new(FIRST_BATCH, b"rejected".to_vec())?;
        assert!(matches!(
            queue.import(rejected.into()).await,
            Err(DeliveryError::Rejected {
                batch_id: FIRST_BATCH,
                error: GrpcError::RejectedBatch(Code::ResourceExhausted),
            })
        ));
        server.abort();
        Ok(())
    }

    #[tokio::test]
    async fn test_reuses_stream_and_reopens_after_mismatched_receipt()
    -> Result<(), Box<dyn std::error::Error>> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let endpoint = Endpoint::from_shared(format!("http://{}", listener.local_addr()?))?;
        let ingest = TestIngest::default();
        let streams = Arc::clone(&ingest.streams);
        let server = tokio::spawn(
            Server::builder()
                .add_service(IngestServer::new(ingest))
                .serve_with_incoming(TcpListenerStream::new(listener)),
        );
        let publisher = GrpcPublisher {
            channel: endpoint.connect_lazy(),
            stream: Arc::default(),
        };
        let batch = |id| Batch::new(Source::KubernetesAudit, id, b"fixture".to_vec());

        let first = publisher.publish(batch(FIRST_BATCH)?).await?;
        assert_eq!(first.batch_id, FIRST_BATCH);
        assert!(matches!(
            publisher.publish(batch(RETRIED_BATCH)?).await,
            Err(GrpcError::ReceiptMismatch)
        ));
        assert_eq!(streams.load(Ordering::Relaxed), 1);

        let retried = publisher.publish(batch(RETRIED_BATCH)?).await?;
        assert_eq!(retried.batch_id, RETRIED_BATCH);
        assert!(retried.duplicate);
        let last = publisher.publish(batch(LAST_BATCH)?).await?;
        assert_eq!(last.batch_id, LAST_BATCH);
        assert_eq!(streams.load(Ordering::Relaxed), 2);
        server.abort();
        Ok(())
    }
}
