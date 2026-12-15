use std::net::IpAddr;
use std::path::Path;

use jiff::Timestamp;
use serde::{Deserialize, Serialize};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::ingest::batch::Source;
use crate::ingest::delivery::{Publisher, Sender};
use crate::ingest::export::{self, CollectError};

// Older exports and field masks can omit the Hubble UUID.
const FLOW_NAMESPACE: Uuid = Uuid::from_u128(0x4776_37c8_34f8_4941_abb8_314f_e8ff_6123);
const BATCH_NAMESPACE: Uuid = Uuid::from_u128(0x6a1f_c2ee_0660_4bc0_81e0_35bb_d24f_902f);

pub(crate) async fn collect<P: Publisher>(
    path: &Path,
    sender: &Sender<P>,
    ready: &Notify,
) -> Result<(), CollectError> {
    export::collect(path, sender, ready, Source::Hubble, BATCH_NAMESPACE, select).await
}

#[derive(Deserialize)]
struct Export {
    flow: Option<Flow>,
}

#[derive(Deserialize)]
struct Flow {
    uuid: Option<String>,
    time: Option<Timestamp>,
    #[serde(default, alias = "nodeName")]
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

fn select(line: &[u8]) -> Option<Vec<u8>> {
    let flow = serde_json::from_slice::<Export>(line)
        .inspect_err(|_| tracing::warn!("invalid Hubble export record"))
        .ok()?
        .flow?;
    let id = match flow.uuid {
        Some(value) => Uuid::parse_str(&value).ok()?,
        None => Uuid::new_v5(&FLOW_NAMESPACE, line),
    };
    if id.is_nil() || flow.node_name.is_empty() {
        return None;
    }

    let addresses = flow.ip?;
    let (protocol, ports) = flow.l4.unwrap_or_default().transport();
    let observation = Observation {
        id: id.to_string(),
        observed_at: flow.time?,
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

    serde_json::to_vec(&observation)
        .inspect_err(|_| tracing::warn!("could not serialize the Hubble observation"))
        .ok()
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
        let bytes = select(&serde_json::to_vec(&record)?).ok_or("missing flow")?;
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
        record["flow"]["uuid"] = Value::Null;
        record["flow"]["drop_reason_desc"] = json!("");
        record["flow"]["destination"] = json!({"namespace":""});
        let line = serde_json::to_vec(&record)?;
        let fallback = select(&line).ok_or("missing fallback ID")?;
        assert_eq!(select(&line), Some(fallback.clone()));
        let replay: Value = serde_json::from_slice(&fallback)?;
        assert_ne!(projected["id"], replay["id"]);
        assert_eq!(replay.get("dropReason"), Some(&Value::Null));
        assert_eq!(replay["destination"].get("namespace"), Some(&Value::Null));

        record["flow"]["IP"] = Value::Null;
        assert!(select(&serde_json::to_vec(&record)?).is_none());
        Ok(())
    }
}
