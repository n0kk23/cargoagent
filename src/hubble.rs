use std::net::IpAddr;
use std::path::Path;
use std::time::Duration;

use garde::Validate;
use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::{NonNilUuid, Uuid};

use crate::ingest::batch::Source;
use crate::ingest::delivery::{DeliveryQueue, Publisher};
use crate::ingest::export::{self, CollectError, RecordSkip};

const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x6a1f_c2ee_0660_4bc0_81e0_35bb_d24f_902f);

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
        Source::Hubble,
        BATCH_NAMESPACE,
        select,
        report_interval,
    )
    .await
}

#[derive(Deserialize)]
struct Export {
    flow: Option<Flow>,
}

#[derive(Deserialize, Validate)]
#[garde(allow_unvalidated)]
struct Flow {
    uuid: Option<String>,
    time: Option<Timestamp>,
    #[serde(default, alias = "nodeName")]
    #[garde(length(min = 1))]
    node_name: String,
    #[serde(default)]
    verdict: Verdict,
    #[serde(alias = "dropReasonDesc")]
    drop_reason_desc: Option<String>,
    #[serde(rename = "IP", alias = "ip")]
    ip: Option<Addresses>,
    l4: Option<Layer4>,
    #[serde(default)]
    source: Workload,
    #[serde(default)]
    destination: Workload,
}

#[derive(Deserialize)]
struct Addresses {
    source: IpAddr,
    destination: IpAddr,
}

#[derive(Default, Deserialize)]
struct Workload {
    namespace: Option<String>,
    #[serde(alias = "podName")]
    pod_name: Option<String>,
}

#[derive(Default, Deserialize)]
struct Layer4 {
    #[serde(rename = "TCP")]
    tcp: Option<Ports>,
    #[serde(rename = "UDP")]
    udp: Option<Ports>,
    #[serde(rename = "SCTP")]
    sctp: Option<Ports>,
    #[serde(rename = "ICMPv4")]
    icmp_v4: Option<serde::de::IgnoredAny>,
    #[serde(rename = "ICMPv6")]
    icmp_v6: Option<serde::de::IgnoredAny>,
    #[serde(rename = "VRRP")]
    vrrp: Option<serde::de::IgnoredAny>,
    #[serde(rename = "IGMP")]
    igmp: Option<serde::de::IgnoredAny>,
}

#[derive(Default, Deserialize)]
struct Ports {
    #[serde(alias = "sourcePort")]
    source_port: Option<u16>,
    #[serde(alias = "destinationPort")]
    destination_port: Option<u16>,
}

impl Layer4 {
    fn transport(self) -> (Protocol, Ports) {
        if let Some(ports) = self.tcp {
            return (Protocol::Tcp, ports);
        }
        if let Some(ports) = self.udp {
            return (Protocol::Udp, ports);
        }
        if let Some(ports) = self.sctp {
            return (Protocol::Sctp, ports);
        }
        let protocol = if self.icmp_v4.is_some() {
            Protocol::Icmpv4
        } else if self.icmp_v6.is_some() {
            Protocol::Icmpv6
        } else if self.vrrp.is_some() {
            Protocol::Vrrp
        } else if self.igmp.is_some() {
            Protocol::Igmp
        } else {
            Protocol::Unknown
        };
        (protocol, Ports::default())
    }
}

#[derive(Serialize)]
#[serde(rename_all = "lowercase")]
enum Protocol {
    Tcp,
    Udp,
    Sctp,
    Icmpv4,
    Icmpv6,
    Vrrp,
    Igmp,
    Unknown,
}

#[derive(Default, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Verdict {
    Forwarded,
    Dropped,
    Error,
    Audit,
    Redirected,
    Traced,
    Translated,
    #[default]
    #[serde(other, rename = "VERDICT_UNKNOWN")]
    Unknown,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Observation {
    id: String,
    observed_at: Timestamp,
    node: String,
    verdict: Verdict,
    drop_reason: Option<String>,
    protocol: Protocol,
    source: Endpoint,
    destination: Endpoint,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Endpoint {
    ip: IpAddr,
    port: Option<u16>,
    namespace: Option<String>,
    pod_name: Option<String>,
}

fn select(line: &[u8]) -> Result<Vec<u8>, RecordSkip> {
    let flow = serde_json::from_slice::<Export>(line)
        .map_err(|_| RecordSkip::InvalidRecord)?
        .flow
        .ok_or(RecordSkip::Filtered)?;
    let addresses = flow.ip.as_ref().ok_or(RecordSkip::Filtered)?;
    flow.validate().map_err(|_| RecordSkip::MissingField)?;
    let raw_id = flow.uuid.as_deref().ok_or(RecordSkip::MissingField)?;
    let id = NonNilUuid::try_from(Uuid::parse_str(raw_id).map_err(|_| RecordSkip::InvalidField)?)
        .map_err(|_| RecordSkip::InvalidField)?;
    let (protocol, ports) = flow.l4.unwrap_or_default().transport();
    let observation = Observation {
        id: id.to_string(),
        observed_at: flow.time.ok_or(RecordSkip::MissingField)?,
        node: flow.node_name,
        verdict: flow.verdict,
        drop_reason: flow.drop_reason_desc.filter(|value| !value.is_empty()),
        protocol,
        source: Endpoint {
            ip: addresses.source,
            port: ports.source_port,
            namespace: flow.source.namespace.filter(|value| !value.is_empty()),
            pod_name: flow.source.pod_name.filter(|value| !value.is_empty()),
        },
        destination: Endpoint {
            ip: addresses.destination,
            port: ports.destination_port,
            namespace: flow.destination.namespace.filter(|value| !value.is_empty()),
            pod_name: flow.destination.pod_name.filter(|value| !value.is_empty()),
        },
    };

    serde_json::to_vec(&observation).map_err(|_| RecordSkip::Projection)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::{Value, json};

    #[test]
    fn test_projects_hubble_ip_flow_without_l7_or_labels() -> Result<(), Box<dyn std::error::Error>>
    {
        let mut rng = fastrand::Rng::with_seed(1);
        let id = Uuid::from_u128(rng.u128(1..)).to_string();
        let observed_at = "2026-12-12T12:00:00.123456789Z";
        let node = format!("cluster-{:x}/worker-{:x}", rng.u32(..), rng.u32(..));
        let source_ip = format!("2001:db8:1::{:x}", rng.u16(1..));
        let destination_ip = format!("2001:db8:2::{:x}", rng.u16(1..));
        let namespace = format!("namespace-{:x}", rng.u32(..));
        let pod = format!("pod-{:x}", rng.u32(..));
        let port = rng.u16(1..);
        let label = format!("k8s:app={:x}", rng.u32(..));
        let url = format!("https://example.test/{:x}", rng.u32(..));

        let mut record = json!({"flow":{
            "uuid":id,
            "time":observed_at,
            "node_name":node,
            "IP":{"source":source_ip,"destination":destination_ip},
            "source":{"namespace":namespace,"pod_name":pod,"labels":[label]},
            "l4":{"TCP":{"destination_port":port}},
            "verdict":"DROPPED",
            "drop_reason_desc":"POLICY_DENIED",
            "l7":{"http":{"url":url}}
        }});
        let bytes = select(&serde_json::to_vec(&record)?)?;
        let projected: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(
            projected,
            json!({
                "id":id,
                "observedAt":observed_at,
                "node":node,
                "source":{"namespace":namespace,"podName":pod,"ip":source_ip,"port":null},
                "destination":{"namespace":null,"podName":null,"ip":destination_ip,"port":port},
                "protocol":"tcp","verdict":"DROPPED","dropReason":"POLICY_DENIED"
            })
        );
        record["flow"]["drop_reason_desc"] = json!("");
        record["flow"]["destination"] = json!({"namespace":""});
        let bytes = select(&serde_json::to_vec(&record)?)?;
        let projected: Value = serde_json::from_slice(&bytes)?;
        assert_eq!(projected.get("dropReason"), Some(&Value::Null));
        assert_eq!(
            projected["destination"].get("namespace"),
            Some(&Value::Null)
        );

        let mut missing_uuid = record.clone();
        missing_uuid["flow"]
            .as_object_mut()
            .ok_or("missing flow object")?
            .remove("uuid");
        assert_eq!(
            select(&serde_json::to_vec(&missing_uuid)?),
            Err(RecordSkip::MissingField)
        );

        for (field, value, reason) in [
            ("node_name", json!(""), RecordSkip::MissingField),
            ("uuid", json!(Uuid::nil()), RecordSkip::InvalidField),
            ("uuid", json!("invalid"), RecordSkip::InvalidField),
            ("time", Value::Null, RecordSkip::MissingField),
        ] {
            let mut invalid = record.clone();
            invalid["flow"][field] = value;
            assert_eq!(
                select(&serde_json::to_vec(&invalid)?),
                Err(reason),
                "{field}"
            );
        }

        record["flow"]["IP"] = Value::Null;
        assert_eq!(
            select(&serde_json::to_vec(&record)?),
            Err(RecordSkip::Filtered)
        );
        Ok(())
    }
}
